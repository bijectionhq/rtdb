use rtdb_format::run_index::RunIndexRef;
use rtdb_format::page_directory::PageDirectory;
use rtdb_format::zone_map::{IndexedPage, IndexedZoneMaps, PageZoneMapBuilder, derive_zone_map_salt};
use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, binary_heap::PeekMut};
use std::io::BufWriter;
use std::ops::Range;
use std::sync::Arc;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{batch::EventBatch, event::PageEvent, metadata::MetadataBuilder, page_limit, parquet::ParquetEventWriter, trie::Cut, trie::PageLimit, trie::cut_pages};
use rtdb_format_keys::DataFormat;
use rtdb_ipc::ArrowFileWriter;
use rtdb_catalog::SegmentUnits;
use rtdb_storage_encoding::{id::{Iid, StatsSeed}, time::EventOp};
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
use tokio_util::sync::CancellationToken;
use crate::compact::cold_tier::ColdTarget;
use super::{MergeOutput, MergePages, OutputSchema, row_bytes};
#[cfg(test)]
use super::MergeConfig;
use rtdb_catalog::io::{open_input, read_page};
use rtdb_scratch::{ScratchFile as SpilledFile, ScratchWriter as SpillWriter};
use super::planner::bucket;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout_step;
use layout_step::{Owner, SplitRoute, TreeRoute, Turn, Visit};

#[derive(Debug)]
pub(crate) struct Leaf {
    page: usize,
    /// The task path is the first `depth` base-four digits of any IID in the page.
    first: Iid,
    depth: usize,
    pub(super) rows: usize,
    /// What the rows take on a page of the output.
    pub(super) bytes: usize,
    pub(super) recency: Option<(Timestamp, Timestamp)>,
}

impl Leaf {
    pub(super) fn of(page: usize, path: &[u8], events: &[PageEvent]) -> Result<Self> {
        let first = events.first().ok_or_else(|| crate::invalid("A merge leaf has no rows"))?.iid;
        if !layout_step::path_fits(path.len()) || !super::planner::matches_path(first, path) {
            return Err(crate::invalid("A merge leaf is outside its task path"));
        }
        let mut bytes = 0usize;
        let mut recency: Option<(Timestamp, Timestamp)> = None;
        for event in events {
            bytes = layout_step::joined(bytes, event.stored_bytes()?).ok_or_else(|| crate::invalid("Compaction row size overflow"))?;
            if let Some(time) = event.recency {
                let (low, high) = recency.unwrap_or((time, time));
                let (low, high) = layout_step::include_recency(low.0, high.0, time.0);
                recency = Some((Timestamp(low), Timestamp(high)));
            }
        }
        Ok(Self { page, first, depth: path.len(), rows: events.len(), bytes, recency })
    }

    fn part(&self, depth: usize) -> Option<u8> {
        layout_step::has_child(self.depth, depth).then(|| bucket(self.first, depth))
    }
}

pub fn cell_boundary(recency: Timestamp, width: i64) -> Result<Timestamp> {
    if width <= 0 { return Err(crate::invalid("Recency cell width must be positive")); }
    let quotient = i128::from(recency.0).div_euclid(i128::from(width)) + i128::from(recency.0.rem_euclid(width) != 0);
    Ok(Timestamp(i64::try_from(quotient * i128::from(width)).map_err(crate::invalid)?))
}

pub fn cell_width(rows: usize, minimum: Timestamp, maximum: Timestamp, page_size: usize) -> Result<Option<i64>> {
    for width in [6 * 3_600_000_000, 24 * 3_600_000_000] {
        let Ok(last) = cell_boundary(maximum, width) else { continue; };
        let first = cell_boundary(minimum, width)?;
        let count = i128::from(last.0 / width) - i128::from(first.0 / width) + 1;
        if rows as i128 >= 4 * page_size as i128 * count { return Ok(Some(width)); }
    }
    Ok(None)
}

enum EventFileWriter {
    Arrow { writer: ArrowFileWriter<SpillWriter>, salt: [u8; 32], pages: Vec<IndexedPage> },
    Parquet(ParquetEventWriter<SpillWriter>),
}

/// Only an Arrow directory stores a zone map for each page.
enum FileIndex {
    Arrow(IndexedZoneMaps),
    Parquet,
}

impl EventFileWriter {
    fn new_for_target(
        target: ColdTarget,
        sink: SpillWriter,
        schema: &arrow_schema::Schema,
        memory: &Arc<MemoryBudget>,
        salt: impl FnOnce() -> [u8; 32],
    ) -> Result<Self> {
        match target.format {
            DataFormat::ArrowIpc => Ok(Self::Arrow {
                writer: ArrowFileWriter::new_reserved_sink(sink, schema, memory)?, salt: salt(), pages: Vec::new(),
            }),
            DataFormat::Parquet => Ok(Self::Parquet(ParquetEventWriter::new_reserved_sink(
                sink,
                schema,
                target.parquet_write_options(),
                memory,
            )?)),
        }
    }

    fn format(&self) -> DataFormat {
        match self {
            Self::Arrow { .. } => DataFormat::ArrowIpc,
            Self::Parquet(_) => DataFormat::Parquet,
        }
    }

    fn write_event_page(&mut self, batch: &arrow_array::RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        match self {
            Self::Arrow { writer, .. } => writer.write_event_page(batch, memory),
            Self::Parquet(writer) => writer.write_event_page(batch, memory),
        }
    }

    fn finish(self) -> Result<(SpilledFile, FileIndex)> {
        match self {
            Self::Arrow { writer, salt, pages } => {
                let data = writer.finish()?.finish().map_err(crate::invalid)?;
                Ok((data, FileIndex::Arrow(IndexedZoneMaps::from_indexed(salt, pages)?)))
            }
            Self::Parquet(writer) => Ok((writer.finish()?.finish().map_err(crate::invalid)?, FileIndex::Parquet)),
        }
    }
}

#[derive(Default)]
enum Ownership {
    #[default]
    Empty,
    Pure(rtdb_storage_encoding::key_id::KeyId),
    Shared,
}

impl Ownership {
    fn observe(&mut self, units: &[rtdb_storage_encoding::key_id::KeyId]) {
        let same = matches!((&*self, units), (Self::Pure(previous), [unit]) if previous == unit);
        *self = match (layout_step::owner(matches!(self, Self::Empty), units.len(), same), units) {
            (Owner::One, [unit]) => Self::Pure(*unit),
            _ => Self::Shared,
        };
    }

    /// The unit that owns a whole file. Only a Parquet file is given to one.
    fn compartment(self, format: DataFormat) -> Option<rtdb_storage_encoding::key_id::KeyId> {
        match self {
            Self::Pure(unit) if matches!(format, DataFormat::Parquet) => Some(unit),
            _ => None,
        }
    }
}

#[derive(Default)]
struct FinalFacts {
    ownership: Ownership,
    earliest_retry_horizon: Option<Timestamp>,
    may_hold_erase: bool,
}

impl FinalFacts {
    /// Both formats judge every final row for receipt deadlines, erasures and exclusive ownership.
    fn observe_rows(
        &mut self, events: &EventBatch, table: &TableRef, memory: &Arc<MemoryBudget>,
        mut index: impl FnMut(&rtdb_format::event::EventRef<'_>, &[rtdb_storage_encoding::key_id::KeyId]),
    ) -> Result<()> {
        let is_receipts = rtdb_fold_core::temporal::time_map::is_receipts_table(table);
        for row in 0..events.len() {
            let event = events.borrow_event(row)?;
            self.may_hold_erase = layout_step::holds_erase(self.may_hold_erase, event.header().op == EventOp::Erase);
            if is_receipts {
                let horizon = rtdb_fold_persisted::live::receipt_horizon(&event)?;
                self.earliest_retry_horizon = rtdb_domain::retry_identity::earlier_horizon(self.earliest_retry_horizon, horizon);
            }
            let units = rtdb_catalog::erasure_units_of(table, &event, memory)?;
            self.ownership.observe(&units);
            index(&event, &units);
        }
        Ok(())
    }
}

struct FinalWriter<'a> {
    facts: FinalFacts,
    data: EventFileWriter,
    metadata: MetadataBuilder,
    units: SegmentUnits,
    table: &'a TableRef,
    label_column: Option<&'a str>,
    schema: &'a OutputSchema,
    arrow_schema: arrow_schema::SchemaRef,
    memory: &'a Arc<MemoryBudget>,
    metadata_charges: Vec<Arc<MemoryReservation>>,
    cancellation: &'a CancellationToken,
}

impl<'a> FinalWriter<'a> {
    fn new(
        input: &'a MergeOutput, table: &'a TableRef, target: ColdTarget, memory: &'a Arc<MemoryBudget>, seed: StatsSeed,
        cancellation: &'a CancellationToken,
    ) -> Result<Self> {
        let schema = &input.schema;
        let arrow_schema = schema.schema()?;
        let sink = input.spill.create().map_err(crate::invalid)?;
        Ok(Self {
            facts: FinalFacts::default(),
            data: EventFileWriter::new_for_target(target, sink, &arrow_schema, memory, || {
                let unit_salt = input.unit_salt.unwrap_or_else(|| deterministic_unit_salt(seed, table, input.recency));
                derive_zone_map_salt(&unit_salt)
            })?,
            metadata: MetadataBuilder::new(schema.recency, true, seed).sketching(),
            units: SegmentUnits::for_table(table),
            table,
            label_column: input.label_column.as_deref(),
            schema, arrow_schema, memory, metadata_charges: Vec::new(), cancellation,
        })
    }

    fn leaf<E: rtdb_format::event::EncodedEvent>(&mut self, events: &[E]) -> Result<usize> {
        crate::unless_closed(self.cancellation)?;
        let batch = self.schema.batch(events, self.memory)?;
        self.page(batch.as_record_batch())
    }

    fn page(&mut self, batch: &arrow_array::RecordBatch) -> Result<usize> {
        crate::unless_closed(self.cancellation)?;
        self.units.observe_page(batch, self.memory)?;
        let events = EventBatch::new(batch.clone())?;
        match &mut self.data {
            EventFileWriter::Arrow { salt, pages, .. } => {
                let mut map = PageZoneMapBuilder::new(salt);
                self.facts.observe_rows(&events, self.table, self.memory, |event, units| {
                    map.observe_event_ref_with_units(event, self.label_column, units);
                })?;
                pages.push(map.finish_indexed());
            }
            EventFileWriter::Parquet(_) => self.facts.observe_rows(&events, self.table, self.memory, |_, _| {})?,
        }
        let (leaf, metadata_charge) = self.metadata.write_leaf_reserved(batch, self.memory)?;
        self.data.write_event_page(batch, self.memory)?;
        self.metadata_charges.push(metadata_charge);
        Ok(leaf)
    }

    fn write_ranges(&mut self, sources: &[(&EventBatch, Range<usize>)]) -> Result<usize> {
        if sources.iter().all(|(page, _)| page.arrow().schema_ref() == &self.arrow_schema) {
            let copied = super::input_io::if_memory_available(rtdb_format::batch::copy_spill_event_ranges(sources, self.memory))?;
            if let Some(batch) = copied.flatten() { return self.page(batch.as_record_batch()); }
        }
        let events = sources.iter().flat_map(|(page, rows)| rows.clone().map(|row| page.borrow_event(row)))
            .collect::<Result<Vec<_>>>()?;
        self.leaf(&events)
    }

    /// Writes the rows of `page`, which share their path of `depth` buckets, as the pages of `limit` and the tree above them.
    fn split_page(&mut self, page: &EventBatch, depth: usize, limit: PageLimit) -> Result<usize> {
        let _scratch = self.memory.reserve(page.len().saturating_mul(64).saturating_add(1024))?;
        let cuts = {
            let ids = cut_iids(page)?;
            let mut bytes = Vec::with_capacity(page.len());
            for row in 0..page.len() {
                if row.is_multiple_of(1024) { crate::unless_closed(self.cancellation)?; }
                bytes.push(page_limit::row_bytes(page.arrow(), row)?);
            }
            cut_pages(&ids, &bytes, limit, depth).ok_or_else(|| crate::invalid("A merged page is not in the order of its IIDs"))?
        };
        let mut written = Vec::with_capacity(cuts.len());
        for cut in cuts {
            let node = match cut {
                Cut::Page(from, to) => self.write_ranges(&[(page, from..to)])?,
                Cut::Branch(places) => self.metadata.write_iid_branch(cut_children(&written, places)?)?,
            };
            written.push(node);
        }
        match written.pop() { Some(root) => Ok(root), None => self.metadata.write_nil() }
    }

    fn tree(&mut self, read: &mut impl FnMut(usize) -> Result<FundedBatch>, leaves: &[Leaf], depth: usize, limit: PageLimit) -> Result<usize> {
        crate::unless_closed(self.cancellation)?;
        let (total, bytes, at_depth) = measured(leaves, depth)?;
        match layout_step::tree_route(leaves.len(), total, at_depth, limit.fits(total, bytes), depth) {
            TreeRoute::Nil => self.metadata.write_nil(),
            TreeRoute::Single => self.single_leaf(read, leaves),
            TreeRoute::Gather => self.gather(read, leaves, total, depth, limit),
            TreeRoute::Deep => Err(crate::invalid("Page tree exceeds IID width")),
            TreeRoute::Branch => self.branch(read, leaves, depth, limit),
        }
    }

    fn branch(&mut self, read: &mut impl FnMut(usize) -> Result<FundedBatch>, leaves: &[Leaf], depth: usize, limit: PageLimit) -> Result<usize> {
        let mut children = [None; 4];
        for (child, matching) in children.iter_mut().zip(branch_groups(leaves, depth)?) {
            if !matching.is_empty() { *child = Some(self.tree(read, matching, depth + 1, limit)?); }
        }
        self.metadata.write_iid_branch(children)
    }

    /// Writes the one page of `leaves`, which fits, without cutting it again.
    fn single_leaf(&mut self, read: &mut impl FnMut(usize) -> Result<FundedBatch>, leaves: &[Leaf]) -> Result<usize> {
        let [leaf] = leaves else { return Err(crate::invalid("A page that is kept whole is not alone")); };
        let page = read_leaf(read, leaf)?;
        if page.as_record_batch().schema() == self.arrow_schema { return self.page(page.as_record_batch()); }
        let _descriptors = self.memory.reserve(rtdb_columnar::ipc::schema_translation_bound(&self.arrow_schema)?)?;
        if let Some(restored) = rtdb_format::ipc::restore_spill_page_schema(page.as_record_batch(), &self.arrow_schema)? {
            return self.page(&restored);
        }
        drop(_descriptors);
        let _charge = self.memory.reserve(super::input_io::decoded_bound(page.as_record_batch())?)?;
        let page = EventBatch::new(page.as_record_batch().clone())?;
        self.write_ranges(&[(&page, 0..leaf.rows)])
    }

    /// Reads all pages of `leaves` and cuts their rows into pages again.
    fn gather(&mut self, read: &mut impl FnMut(usize) -> Result<FundedBatch>, leaves: &[Leaf], total: usize, depth: usize, limit: PageLimit) -> Result<usize> {
        let mut pages = Vec::with_capacity(leaves.len());
        let mut charges = Vec::with_capacity(leaves.len());
        for leaf in leaves {
            let page = read_leaf(read, leaf)?;
            charges.push(self.memory.reserve(super::input_io::decoded_bound(page.as_record_batch())?)?);
            pages.push(self.restored_page(&page)?);
        }
        if total == 0 { return self.metadata.write_nil(); }
        if let [page] = pages.as_slice() {
            return self.split_page(page, depth, limit);
        }
        let sources = pages.iter().map(|page| (page, 0..page.len())).collect::<Vec<_>>();
        self.write_ranges(&sources)
    }

    /// The rows of a spilled page under the schema of the output.
    fn restored_page(&self, page: &FundedBatch) -> Result<EventBatch> {
        let restored = if page.as_record_batch().schema_ref() == &self.arrow_schema {
            None
        } else {
            rtdb_format::ipc::restore_spill_page_schema(page.as_record_batch(), &self.arrow_schema)?
        };
        EventBatch::new(restored.unwrap_or_else(|| page.as_record_batch().clone()))
    }
}

/// Current pages already store the contiguous IID slice needed by the page cutter.
fn cut_iids(page: &EventBatch) -> Result<Cow<'_, [[u8; 16]]>> {
    let view = page.iids()?;
    if let Some(keys) = view.plain_keys() { return Ok(Cow::Borrowed(keys)); }
    let mut keys = Vec::with_capacity(page.len());
    for row in 0..page.len() { keys.push(view.get(row)?.0); }
    Ok(Cow::Owned(keys))
}

/// The planner visits each bucket to completion before starting its sibling.
/// A task writes at most one leaf to this output, so each bucket still occupies one slice.
fn branch_groups(leaves: &[Leaf], depth: usize) -> Result<[&[Leaf]; 4]> {
    let mut groups: [&[Leaf]; 4] = [&[]; 4];
    for group in leaves.chunk_by(|left, right| left.part(depth) == right.part(depth)) {
        let part = group.first().and_then(|leaf| leaf.part(depth))
            .ok_or_else(|| crate::invalid("A merge branch has a leaf without a child bucket"))?;
        let slot = groups.get_mut(usize::from(part));
        let vacant = layout_step::vacant_child(slot.as_ref().map(|prior| prior.len()));
        let slot = slot.filter(|_| vacant)
            .ok_or_else(|| crate::invalid("A merge branch visits a child bucket twice"))?;
        *slot = group;
    }
    Ok(groups)
}

/// The rows and the bytes of all `leaves`, and whether the path of the first one ends at `depth`.
fn measured(leaves: &[Leaf], depth: usize) -> Result<(usize, usize, bool)> {
    let (mut total, mut bytes) = (0usize, 0usize);
    for leaf in leaves {
        total = layout_step::joined(total, leaf.rows).ok_or_else(|| crate::invalid("Page tree row count overflow"))?;
        bytes = bytes.saturating_add(leaf.bytes);
    }
    Ok((total, bytes, layout_step::stands_at(leaves.first().map(|leaf| leaf.depth), depth)))
}

/// The written nodes that a cut names as the children of its branch.
fn cut_children(written: &[usize], places: [Option<usize>; 4]) -> Result<[Option<usize>; 4]> {
    let mut children = [None; 4];
    for (child, place) in children.iter_mut().zip(places) {
        let Some(place) = place else { continue };
        *child = Some(*written.get(place).ok_or_else(|| crate::invalid("A page tree names a child before it is written"))?);
    }
    Ok(children)
}

/// The page of `leaf`, which has as many rows as its page tree says.
fn read_leaf(read: &mut impl FnMut(usize) -> Result<FundedBatch>, leaf: &Leaf) -> Result<FundedBatch> {
    let page = read(leaf.page)?;
    if !layout_step::rows_agree(page.as_record_batch().num_rows(), leaf.rows) { return Err(crate::invalid("Merge page row count differs from its page tree")); }
    Ok(page)
}

/// Each event points into the funded page.
/// The trie takes its own charge for a retained row before this cursor advances.
struct HistoricalPage {
    events: EventBatch,
    bounds: Option<(Timestamp, Timestamp)>,
    _charge: Arc<MemoryReservation>,
}

impl HistoricalPage {
    fn open(batch: &FundedBatch, leaf: &Leaf, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let charge = memory.reserve(super::input_io::page_events_bound(1)?)?;
        let events = EventBatch::new(batch.as_record_batch().clone())?;
        if !layout_step::rows_agree(events.len(), leaf.rows) { return Err(crate::invalid("Merge page row count differs from its page tree")); }
        Ok(Self { events, bounds: leaf.recency, _charge: charge })
    }

    fn visit(
        &self, cancellation: &CancellationToken, mut selected: impl FnMut(usize) -> Result<bool>,
        mut emit: impl FnMut(PageEvent) -> Result<()>,
    ) -> Result<()> {
        let event_at = self.events.prepare_page_events()?;
        for row in 0..self.events.len() {
            if row.is_multiple_of(1024) { crate::unless_closed(cancellation)?; }
            if selected(row)? { emit(event_at(row)?)?; }
        }
        Ok(())
    }

    /// EventBatch has checked the type and absence of nulls in the first column named `_recency`.
    /// Read only that column until the row is due, and round the earliest future time just once.
    fn visit_cell(
        &self, boundary: Timestamp, width: i64, cancellation: &CancellationToken, emit: impl FnMut(PageEvent) -> Result<()>,
    ) -> Result<Option<Timestamp>> {
        let (low, high) = self.bounds.ok_or_else(|| crate::invalid("Historical spill has no leaf recency bounds"))?;
        let times = self.events.arrow().column_by_name("_recency")
            .and_then(|column| column.as_any().downcast_ref::<arrow_array::TimestampMicrosecondArray>())
            .ok_or_else(|| crate::invalid("Historical row has no recency"))?.values();
        let mut next = None;
        self.visit(cancellation, |row| {
            let time = times.get(row).copied().filter(|time| (low.0..=high.0).contains(time))
                .ok_or_else(|| crate::invalid("Historical row lies outside its leaf recency bounds"))?;
            Ok(in_cell(time, boundary, width, &mut next))
        }, emit)?;
        next.map(|time| cell_boundary(Timestamp(time), width)).transpose()
    }
}

/// A cell ending at `boundary` holds `(boundary - width, boundary]`.
/// Equivalently, its boundary lies in `[time, time + width - 1]`, clipped to representable instants.
fn in_cell(time: i64, boundary: Timestamp, width: i64, next: &mut Option<i64>) -> bool {
    match layout_step::visit(time, time.saturating_add(width - 1), boundary.0) {
        Visit::Passed => false,
        Visit::Here => true,
        Visit::Later => {
            *next = Some(layout_step::earlier(*next, time));
            false
        }
    }
}

struct Level { depth: usize, current: usize, children: [Option<usize>; 4] }

/// Levels are consecutive, and every split or turn leaves the last row in their current buckets.
/// Skip the partition prefix and count the equal big-endian pairs of bits within the open path.
fn left_level(spine: &[Level], previous: Iid, next: Iid) -> Option<usize> {
    let start = spine.first()?.depth;
    let changed = u128::from_be_bytes(previous.0) ^ u128::from_be_bytes(next.0);
    let common = (changed << (2 * start)).leading_zeros() as usize / 2;
    (common < spine.len()).then_some(common)
}

/// Puts `node` under `bucket` of an IID branch.
fn place(children: &mut [Option<usize>; 4], bucket: usize, node: usize) -> Result<()> {
    *children.get_mut(bucket).ok_or_else(|| crate::invalid("An IID branch has four buckets"))? = Some(node);
    Ok(())
}

/// Writes the leading rows of each bucket before the current one of `level`, and counts them.
fn close_buckets(rows: &[PageEvent], level: &mut Level, output: &mut FinalWriter<'_>) -> Result<usize> {
    let depth = level.depth;
    let mut rest = rows;
    while let Some(part) = rest.first().map(|row| bucket(row.iid, depth)).filter(|part| usize::from(*part) != level.current) {
        let (page, after) = rest.split_at(rest.partition_point(|event| bucket(event.iid, depth) == part));
        place(&mut level.children, usize::from(part), output.leaf(page)?)?;
        rest = after;
    }
    Ok(layout_step::closed_rows(rows.len(), rest.len()))
}

enum Open { Rows, Entity(Vec<(Timestamp, usize)>) }
struct StreamingTrie {
    spine: Vec<Level>,
    open: Open,
    rows: Vec<PageEvent>,
    charge: MemoryReservation,
    /// What each of `rows` takes on a page, and all of them together.
    weights: Vec<usize>,
    bytes: usize,
    start_depth: usize,
    limit: PageLimit,
}

impl StreamingTrie {
    fn new(start_depth: usize, limit: PageLimit, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let charge = Arc::into_inner(memory.reserve(0)?).ok_or_else(|| crate::invalid("Shared reservation for a new streaming trie"))?;
        Ok(Self { spine: Vec::new(), open: Open::Rows, rows: Vec::new(), charge, weights: Vec::new(), bytes: 0, start_depth, limit })
    }
    fn next_depth(&self) -> usize { layout_step::next_depth(self.spine.last().map(|level| level.depth), self.start_depth) }

    fn row_charge(event: &PageEvent) -> Result<usize> {
        layout_step::doubled(row_bytes(event)?).ok_or_else(|| crate::invalid("Streaming row allocation overflow"))
    }

    /// The rows never change in the buffer, so each released row has the document size it cached at admission.
    fn discard_head(&mut self, count: usize) -> Result<()> {
        if count == 0 { return Ok(()); }
        if count == self.rows.len() {
            self.rows.clear();
            self.weights.clear();
            self.bytes = 0;
            return self.charge.settle_to(0);
        }
        let head = self.rows.get(..count).ok_or_else(|| crate::invalid("Streaming page exceeds its buffered rows"))?;
        let remaining = head.iter().try_fold(self.charge.bytes(), |held, event| {
            held.checked_sub(Self::row_charge(event)?).ok_or_else(|| crate::invalid("Streaming page exceeds its reservation"))
        })?;
        self.rows.drain(..count);
        self.bytes = self.bytes.checked_sub(self.weights.drain(..count).sum())
            .ok_or_else(|| crate::invalid("Streaming page exceeds its buffered bytes"))?;
        self.charge.settle_to(remaining)
    }

    fn entity_page(&mut self, count: usize, output: &mut FinalWriter<'_>) -> Result<()> {
        let page = self.rows.get(..count).ok_or_else(|| crate::invalid("Entity page is longer than its rows"))?;
        let recent = page.iter().filter_map(|event| event.recency).max().ok_or_else(|| crate::invalid("Entity recency page has no recency"))?;
        let index = output.leaf(page)?;
        let Open::Entity(pages) = &mut self.open else { return Err(crate::invalid("Entity page has no entity state")); };
        pages.push((recent, index));
        self.discard_head(count)
    }

    fn close_open(&mut self, output: &mut FinalWriter<'_>) -> Result<usize> {
        if matches!(self.open, Open::Entity(_)) {
            self.entity_page(self.rows.len(), output)?;
            let Open::Entity(mut pages) = std::mem::replace(&mut self.open, Open::Rows) else { return Err(crate::invalid("Entity state disappeared")); };
            pages.sort_by_key(|page| page.0);
            output.metadata.write_recency_branch(pages)
        } else {
            let index = output.leaf(&self.rows)?;
            self.discard_head(self.rows.len())?;
            Ok(index)
        }
    }

    fn pop_to(&mut self, length: usize, output: &mut FinalWriter<'_>) -> Result<()> {
        while self.spine.len() > length {
            let level = self.spine.pop().ok_or_else(|| crate::invalid("Missing IID trie level"))?;
            let node = output.metadata.write_iid_branch(level.children)?;
            let parent = self.spine.last_mut().ok_or_else(|| crate::invalid("IID trie parent is missing"))?;
            place(&mut parent.children, parent.current, node)?;
        }
        Ok(())
    }

    fn split(&mut self, output: &mut FinalWriter<'_>) -> Result<()> {
        let (first, last) = self.ends()?;
        match layout_step::split_route(matches!(self.open, Open::Entity(_)), first == last) {
            SplitRoute::Page => {}
            SplitRoute::Entity => self.open = Open::Entity(Vec::new()),
            SplitRoute::Buckets => return self.split_buckets(last, output),
        }
        self.entity_page(self.limit.first_page(&self.weights), output)
    }

    /// The IIDs of the first and the last row that is held.
    fn ends(&self) -> Result<(Iid, Iid)> {
        let (Some(first), Some(last)) = (self.rows.first(), self.rows.last()) else { return Err(crate::invalid("Cannot split empty IID page")); };
        Ok((first.iid, last.iid))
    }

    /// Writes every bucket before that of `last` at the next depth, and opens a level there.
    fn split_buckets(&mut self, last: Iid, output: &mut FinalWriter<'_>) -> Result<()> {
        let depth = self.next_depth();
        if !layout_step::depth_fits(depth) { return Err(crate::invalid("Distinct IIDs exceed trie depth")); }
        let mut level = Level { depth, current: usize::from(bucket(last, depth)), children: [None; 4] };
        let closed = close_buckets(&self.rows, &mut level, output)?;
        self.spine.push(level);
        self.discard_head(closed)
    }

    fn separate_entity(&mut self, iid: Iid, output: &mut FinalWriter<'_>) -> Result<()> {
        let previous = self.rows.first().ok_or_else(|| crate::invalid("Entity page has no rows"))?.iid;
        let mut depth = self.next_depth();
        while layout_step::depth_fits(depth) && bucket(previous, depth) == bucket(iid, depth) {
            self.spine.push(Level { depth, current: usize::from(bucket(iid, depth)), children: [None; 4] });
            depth += 1;
        }
        if !layout_step::depth_fits(depth) { return Err(crate::invalid("Cannot separate equal IIDs")); }
        let mut level = Level { depth, current: usize::from(bucket(iid, depth)), children: [None; 4] };
        place(&mut level.children, usize::from(bucket(previous, depth)), self.close_open(output)?)?;
        self.spine.push(level);
        Ok(())
    }

    /// Closes what a row of `iid` cannot join.
    fn turn_to(&mut self, iid: Iid, output: &mut FinalWriter<'_>) -> Result<()> {
        let left = self.rows.last().and_then(|row| left_level(&self.spine, row.iid, iid));
        let other = self.rows.first().map(|row| row.iid != iid);
        match layout_step::turn(left, matches!(self.open, Open::Entity(_)), other) {
            Turn::Leave(index) => self.leave(index, iid, output),
            Turn::Separate => self.separate_entity(iid, output),
            Turn::Stay => Ok(()),
        }
    }

    /// Closes every level below the one at `index`, where `iid` takes another bucket.
    fn leave(&mut self, index: usize, iid: Iid, output: &mut FinalWriter<'_>) -> Result<()> {
        let child = self.close_open(output)?;
        let level = self.spine.last_mut().ok_or_else(|| crate::invalid("Missing IID trie level"))?;
        place(&mut level.children, level.current, child)?;
        self.pop_to(index + 1, output)?;
        let level = self.spine.last_mut().ok_or_else(|| crate::invalid("Missing IID trie level"))?;
        level.current = usize::from(bucket(iid, level.depth));
        Ok(())
    }

    fn add(&mut self, event: PageEvent, output: &mut FinalWriter<'_>) -> Result<()> {
        self.turn_to(event.iid, output)?;
        self.buffer(event)?;
        while !self.limit.fits(self.rows.len(), self.bytes) { self.split(output)?; }
        Ok(())
    }

    fn buffer(&mut self, event: PageEvent) -> Result<()> {
        self.charge.extend(Self::row_charge(&event)?)?;
        let bytes = event.stored_bytes()?;
        self.bytes = layout_step::joined(self.bytes, bytes).ok_or_else(|| crate::invalid("Streaming row allocation overflow"))?;
        self.weights.push(bytes);
        self.rows.push(event);
        Ok(())
    }

    fn finish(mut self, output: &mut FinalWriter<'_>) -> Result<usize> {
        if layout_step::trie_empty(self.rows.len(), self.spine.len()) { return output.metadata.write_nil(); }
        let root = self.close_open(output)?;
        if self.spine.is_empty() { return Ok(root); }
        let level = self.spine.last_mut().ok_or_else(|| crate::invalid("Missing IID trie level"))?;
        place(&mut level.children, level.current, root)?;
        self.pop_to(1, output)?;
        let [top] = self.spine.as_slice() else { return Err(crate::invalid("Missing IID trie level")); };
        output.metadata.write_iid_branch(top.children)
    }
}

pub(crate) struct Normalized {
    pub(crate) compartment: Option<rtdb_storage_encoding::key_id::KeyId>,
    pub(crate) data: SpilledFile,
    pub(crate) format: DataFormat,
    pub(crate) metadata: SpilledFile,
    pub(crate) summary: rtdb_catalog::proto::publication::Summary,
    pub(crate) run_index: Option<RunIndexRef>,
    pub(crate) unit_filter: Vec<u8>,
    /// The exact fingerprints of the units the output's rows are attached to (SHARD-v2 §5.1 K11), which its sidecar holds.
    pub(crate) unit_set: rtdb_catalog::UnitSet,
}

#[cfg(test)]
pub(super) fn normalize(input: &MergeOutput, table: &TableRef, config: &MergeConfig, memory: &Arc<MemoryBudget>, seed: StatsSeed,
    cancellation: &CancellationToken) -> Result<Normalized> {
    let target = config.target_for_output(input.recency, input.max_recency())?;
    normalize_with_target(input, table, target, memory, seed, cancellation)
}

pub(super) fn normalize_with_target(input: &MergeOutput, table: &TableRef, target: ColdTarget, memory: &Arc<MemoryBudget>, seed: StatsSeed,
    cancellation: &CancellationToken) -> Result<Normalized> {
    crate::unless_closed(cancellation)?;
    let limit = PageLimit::of_rows(target.row_group_rows.max(1));
    match &input.pages {
        MergePages::Retained(retained) => normalize_to_files(input, table, target, memory, seed, cancellation, |output| {
            let read = |page: usize| retained.batches.get(page).cloned().ok_or_else(|| crate::invalid("Retained merge page is missing"));
            normalize_pages(output, read, input, limit)
        }),
        MergePages::Spilled(file) => {
            let (mut reader, _reader_charge) = open_input(file.open().map_err(crate::invalid)?, memory)?;
            normalize_to_files(input, table, target, memory, seed, cancellation, |output| {
                normalize_pages(output, |page| read_page(&mut reader, page, memory), input, limit)
            })
        }
        _ => Err(crate::invalid("Merge pages are not ready for normalization")),
    }
}

fn normalize_to_files(input: &MergeOutput, table: &TableRef, target: ColdTarget, memory: &Arc<MemoryBudget>, seed: StatsSeed,
    cancellation: &CancellationToken, pages: impl FnOnce(&mut FinalWriter<'_>) -> Result<()>,
) -> Result<Normalized> {
    let mut output = FinalWriter::new(input, table, target, memory, seed, cancellation)?;
    pages(&mut output)?;
    let format = output.data.format();
    let (data, index) = output.data.finish()?;
    output.metadata.require_placed(&input.part)?;
    let iids = output.metadata.iid_prefixes();
    let (metadata, run_index, mut details) = write_metadata(input, &data, output.metadata, index, memory)?;
    details.record_format(format);
    let summary = rtdb_catalog::proto::publication::Summary {
        metadata: Some(details),
        earliest_retry_horizon: output.facts.earliest_retry_horizon.map(|time| time.0),
        // The catalog admits a row left out behind an erase only where an input records one, or an erase patched a page.
        may_hold_erase: Some(output.facts.may_hold_erase),
        ..Default::default()
    }
    .with_iid_prefixes(iids);
    let evidence = output.units.finish()?;
    Ok(Normalized {
        compartment: output.facts.ownership.compartment(format),
        data,
        format,
        metadata,
        summary,
        run_index,
        unit_filter: evidence.filter,
        unit_set: evidence.set,
    })
}

/// Writes the metadata file of `data`. Only an Arrow file has a run index over its page directory.
fn write_metadata(
    input: &MergeOutput, data: &SpilledFile, metadata: MetadataBuilder, index: FileIndex, memory: &Arc<MemoryBudget>,
) -> Result<(SpilledFile, Option<RunIndexRef>, rtdb_format::trie::proto::TrieMetadata)> {
    match index {
        FileIndex::Arrow(indexed) => {
            let directory_pages = PageDirectory::capture(&mut data.open().map_err(crate::invalid)?, memory)?
                .with_zone_maps(indexed)?;
            let serialization = metadata.serialization_bound()?.checked_add(directory_pages.serialization_bound()?)
                .ok_or_else(|| crate::invalid("Compaction metadata allocation exceeds addressable memory"))?;
            let _metadata_serialization = memory.reserve(serialization)?;
            let (metadata_file, details) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
            let sink = input.spill.create().map_err(crate::invalid)?;
            let (sink, run_index) = metadata_file.write_run_index(&directory_pages, BufWriter::with_capacity(8 * 1024, sink), memory)?;
            let metadata = sink.into_inner().map_err(crate::invalid)?.finish().map_err(crate::invalid)?;
            Ok((metadata, Some(run_index), details))
        }
        FileIndex::Parquet => {
            let _metadata_serialization = memory.reserve(metadata.serialization_bound()?)?;
            let (metadata_file, details) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
            let sink = input.spill.create().map_err(crate::invalid)?;
            let sink = metadata_file.write_to(BufWriter::with_capacity(8 * 1024, sink), memory)?;
            let metadata = sink.into_inner().map_err(crate::invalid)?.finish().map_err(crate::invalid)?;
            Ok((metadata, None, details))
        }
    }
}

fn deterministic_unit_salt(seed: StatsSeed, table: &TableRef, recency: Option<rtdb_storage_encoding::calendar::CivilDate>) -> [u8; 32] {
    use sha2::{Digest as _, Sha256};

    let mut hash = Sha256::new_with_prefix(b"rtdb/compaction-zone-map-unit-salt/v1\0");
    hash.update(seed.bloom.0.to_be_bytes());
    hash.update(seed.bloom.1.to_be_bytes());
    hash.update(seed.hll_hash(0).to_be_bytes());
    hash.update(seed.hll_hash(1).to_be_bytes());
    hash.update((table.schema.len() as u64).to_be_bytes());
    hash.update(table.schema.as_bytes());
    hash.update((table.table.len() as u64).to_be_bytes());
    hash.update(table.table.as_bytes());
    if let Some(date) = recency {
        hash.update([1u8]);
        hash.update(date.epoch_day().to_be_bytes());
    } else {
        hash.update([0u8]);
    }
    hash.finalize().into()
}

fn normalize_pages(
    output: &mut FinalWriter<'_>, mut read: impl FnMut(usize) -> Result<FundedBatch>, input: &MergeOutput, limit: PageLimit,
) -> Result<()> {
    if !input.schema.recency {
        output.tree(&mut read, &input.leaves, 0, limit)?;
        return Ok(());
    }
    if input.leaves.is_empty() {
        output.metadata.write_nil()?;
        return Ok(());
    }
    let (minimum, maximum, rows) = recency_range(&input.leaves)?;
    match cell_width(rows, minimum, maximum, limit.rows)? {
        Some(width) => write_cells(output, &mut read, input, limit, cell_boundary(minimum, width)?, width),
        None => write_undivided(output, &mut read, input, limit),
    }
}

/// The earliest and the latest recency of the rows of `leaves`, and their count.
fn recency_range(leaves: &[Leaf]) -> Result<(Timestamp, Timestamp, usize)> {
    let mut bounds: Option<(Timestamp, Timestamp)> = None;
    let mut rows = 0usize;
    for leaf in leaves {
        rows = layout_step::joined(rows, leaf.rows).ok_or_else(|| crate::invalid("Historical row count overflow"))?;
        if let Some((low, high)) = leaf.recency {
            let (minimum, maximum) = bounds.unwrap_or((low, high));
            bounds = Some((minimum.min(low), maximum.max(high)));
        }
    }
    let (minimum, maximum) = bounds.ok_or_else(|| crate::invalid("Historical spill has no recency range"))?;
    Ok((minimum, maximum, rows))
}

/// Writes all rows as one trie, without recency cells.
fn write_undivided(
    output: &mut FinalWriter<'_>, read: &mut impl FnMut(usize) -> Result<FundedBatch>, input: &MergeOutput, limit: PageLimit,
) -> Result<()> {
    let mut trie = StreamingTrie::new(0, limit, output.memory)?;
    let (memory, cancellation) = (output.memory, output.cancellation);
    for leaf in &input.leaves {
        crate::unless_closed(cancellation)?;
        let batch = read(leaf.page)?;
        let page = HistoricalPage::open(&batch, leaf, memory)?;
        page.visit(cancellation, |_| Ok(true), |event| trie.add(event, output))?;
    }
    trie.finish(output)?;
    Ok(())
}

/// Writes one trie for each recency cell from `first` on, under a recency branch at the path of the partition.
fn write_cells(
    output: &mut FinalWriter<'_>, read: &mut impl FnMut(usize) -> Result<FundedBatch>, input: &MergeOutput, limit: PageLimit,
    first: Timestamp, width: i64,
) -> Result<()> {
    let children = replay_cells(output, read, input, limit, first, width)?;
    let mut child = output.metadata.write_recency_branch(children)?;
    for bucket in input.part.iter().rev() {
        let mut children = [None; 4]; place(&mut children, usize::from(*bucket), child)?;
        child = output.metadata.write_iid_branch(children)?;
    }
    Ok(())
}

/// Only one trie holds rows.
/// Each leaf with later rows waits at its first remaining cell, ordered there by its position in the merge.
fn replay_cells(
    output: &mut FinalWriter<'_>, read: &mut impl FnMut(usize) -> Result<FundedBatch>, input: &MergeOutput, limit: PageLimit,
    first: Timestamp, width: i64,
) -> Result<Vec<(Timestamp, usize)>> {
    let memory = output.memory;
    let start = |boundary| StreamingTrie::new(input.part.len(), limit, memory).map(|trie| Cell { boundary, width, trie });
    let mut cell = start(first)?;
    let mut pending = cell.first_pass(output, read, &input.leaves)?;
    let mut children = Vec::new();
    while let Some(mut head) = pending.visits.peek_mut() {
        let Reverse((boundary, index)) = *head;
        if layout_step::change_cell(cell.boundary.0, boundary.0) {
            children.push((cell.boundary, cell.trie.finish(output)?));
            cell = start(boundary)?;
        }
        let leaf = input.leaves.get(index).ok_or_else(|| crate::invalid("Historical spill is missing a scheduled leaf"))?;
        match cell.add_leaf(output, read, leaf)? {
            Some(next) => *head = Reverse((next, index)),
            None => { let _ = PeekMut::pop(head); }
        }
    }
    children.push((cell.boundary, cell.trie.finish(output)?));
    Ok(children)
}

struct PendingCells {
    visits: BinaryHeap<Reverse<(Timestamp, usize)>>,
    _charge: Arc<MemoryReservation>,
}

/// The recency cell that is written.
struct Cell {
    boundary: Timestamp,
    width: i64,
    trie: StreamingTrie,
}

impl Cell {
    /// Only leaves ending after the first boundary need a slot.
    /// Later visits replace or remove their slot, so the heap never grows.
    fn first_pass(
        &mut self, output: &mut FinalWriter<'_>, read: &mut impl FnMut(usize) -> Result<FundedBatch>, leaves: &[Leaf],
    ) -> Result<PendingCells> {
        let later = leaves.iter().filter(|leaf| leaf.recency.is_some_and(|(_, high)| layout_step::needs_replay(high.0, self.boundary.0))).count();
        let charge = output.memory.reserve(later.saturating_mul(size_of::<Reverse<(Timestamp, usize)>>()))?;
        let mut waiting = Vec::with_capacity(later);
        for (index, leaf) in leaves.iter().enumerate() {
            if let Some(next) = self.add_leaf(output, read, leaf)? {
                if layout_step::replay_full(waiting.len(), later) { return Err(crate::invalid("Historical spill exceeds its leaf recency bounds")); }
                waiting.push(Reverse((next, index)));
            }
        }
        Ok(PendingCells { visits: BinaryHeap::from(waiting), _charge: charge })
    }

    /// Returns only this leaf's next occupied cell, even if other leaves have rows in the gap.
    fn add_leaf(
        &mut self, output: &mut FinalWriter<'_>, read: &mut impl FnMut(usize) -> Result<FundedBatch>, leaf: &Leaf,
    ) -> Result<Option<Timestamp>> {
        crate::unless_closed(output.cancellation)?;
        let (first, last) = self.cells_of(leaf)?;
        match layout_step::visit(first.0, last.0, self.boundary.0) {
            Visit::Passed => Ok(None),
            Visit::Later => Ok(Some(first)),
            Visit::Here => {
                let batch = read(leaf.page)?;
                let page = HistoricalPage::open(&batch, leaf, output.memory)?;
                let cancellation = output.cancellation;
                page.visit_cell(self.boundary, self.width, cancellation, |event| self.trie.add(event, output))
            }
        }
    }

    /// The cells of the oldest and the newest row of `leaf`.
    fn cells_of(&self, leaf: &Leaf) -> Result<(Timestamp, Timestamp)> {
        let Some((lower, upper)) = leaf.recency
            else { return Err(crate::invalid("Historical spill has no leaf recency bounds")); };
        Ok((cell_boundary(lower, self.width)?, cell_boundary(upper, self.width)?))
    }
}

#[cfg(test)]
mod recency_cell_tests {
    use super::*;

    #[test]
    fn page_cuts_borrow_sliced_plain_iids_and_expand_only_encoded_runs() -> Result<()> {
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_storage_encoding::logical::RunEndWidth;
        use rtdb_value::time::Interval;
        let rows = [0u8, 0, 0, 64, 128, 128, 128].map(|n| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([n; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
            recency: None, operation: StoredOperation::DELETE,
        });
        for encoding in [None, Some(RunEndWidth::I16), Some(RunEndWidth::I32), Some(RunEndWidth::I64)] {
            let batch = rtdb_format::batch::build_event_batch(&rows, None, encoding)?;
            let page = EventBatch::new(batch.slice(1, 5))?;
            let ids = cut_iids(&page)?;
            if let Cow::Borrowed(slice) = &ids {
                assert!(std::ptr::eq(*slice, page.iids()?.plain_keys().unwrap()));
            }
            assert_eq!(matches!(&ids, Cow::Borrowed(_)), encoding.is_none());
            assert!(ids.iter().copied().eq(rows[1..6].iter().map(|event| event.iid.0)));
            let cuts = cut_pages(&ids, &[1; 5], PageLimit::of_rows(1), 0).unwrap();
            assert!(matches!(cuts.as_slice(), [Cut::Page(0, 2), Cut::Page(2, 3), Cut::Page(3, 5), Cut::Branch(_)]));
        }
        Ok(())
    }

    #[test]
    fn the_first_changed_open_bucket_agrees_with_walking_every_level() {
        let previous = Iid([0x1b; 16]);
        let change = |bits: u128| Iid((u128::from_be_bytes(previous.0) ^ bits).to_be_bytes());
        for start in 0..=64 {
            let levels: Vec<_> = (start..64).map(|depth| Level {
                depth, current: usize::from(bucket(previous, depth)), children: [None; 4],
            }).collect();
            for length in 0..=levels.len() {
                let spine = &levels[..length];
                for next in (0..128).map(|bit| change(1u128 << bit)).chain([previous, change(u128::MAX), change((1 << 127) | 1)]) {
                    let walked = spine.iter().position(|level| usize::from(bucket(next, level.depth)) != level.current);
                    assert_eq!(left_level(spine, previous, next), walked);
                }
            }
        }
    }

    #[test]
    fn raw_recency_selection_agrees_with_rounding_each_time_at_signed_boundaries() -> Result<()> {
        for width in [1, 7, 6 * 3_600_000_000, 24 * 3_600_000_000, i64::MAX] {
            let first = cell_boundary(Timestamp::MIN, width)?;
            let last = Timestamp((i64::MAX / width) * width);
            for boundary in [first, Timestamp(-width), Timestamp(0), Timestamp(width), last] {
                let mut next = None;
                let mut expected = None;
                for time in [
                    i64::MAX, boundary.0.saturating_add(width), boundary.0.saturating_add(1), boundary.0,
                    boundary.0.saturating_sub(width - 1), boundary.0.saturating_sub(width), i64::MIN,
                ] {
                    let rounded = cell_boundary(Timestamp(time), width);
                    assert_eq!(in_cell(time, boundary, width, &mut next), rounded.ok() == Some(boundary));
                    if time > boundary { expected = Some(time); }
                }
                assert_eq!(next, expected);
            }
        }
        Ok(())
    }

    #[test]
    fn sparse_leaves_replay_only_at_occupied_cells_in_original_leaf_order() -> Result<()> {
        use rtdb_format::{
            event::{EventPositionLayout, StoredEvent, StoredOperation},
            ipc::ArrowFile, metadata::{MetadataFile, MetadataNode},
        };
        use rtdb_storage_encoding::{calendar::CivilDate, logical::RunEndWidth};
        use rtdb_value::time::Interval;
        const WIDTH: i64 = 6 * 3_600_000_000;
        let memory = MemoryBudget::new(32 << 20);
        let cancel = CancellationToken::new();
        let schema = OutputSchema {
            put: None, iid_encoding: Some(RunEndWidth::I32), recency: true,
            include_origins: false, include_units: false, include_retry_horizons: false,
            positions: EventPositionLayout::Unpositioned, redacted_leg: false,
        };
        let spill = rtdb_scratch::ScratchRegion::in_directory(
            rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), u64::MAX,
        ).unwrap();
        let mut input = MergeOutput::pending(spill, Some(CivilDate::from_epoch_day(1)?), &[], schema);
        let mut batches = Vec::new();
        let mut expected = Vec::new();
        for (page, times) in [[0, 3 * WIDTH], [2 * WIDTH, 2 * WIDTH], [-WIDTH, 3 * WIDTH - 1], [1, WIDTH + 1]].into_iter().enumerate() {
            let rows = (0..10).map(|row| StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None,
                iid: Iid([(page * 64 + row) as u8; 16]), system_from: Timestamp(-2 * WIDTH), valid_time: Interval::ALL,
                recency: Some(Timestamp(times[row % 2])), operation: StoredOperation::DELETE,
            }).collect::<Vec<_>>();
            for row in &rows { expected.push((cell_boundary(row.recency.unwrap(), WIDTH)?, row.iid, row.recency)); }
            let batch = rtdb_format::batch::build_event_batch(&rows, None, Some(RunEndWidth::I32))?;
            input.record_leaf(&[page as u8], &EventBatch::new(batch.clone())?.page_events()?)?;
            batches.push(FundedBatch::admit_raw(batch, &memory)?);
        }
        let mut reads = Vec::new();
        let target = ColdTarget::arrow(2);
        let normalized = normalize_to_files(
            &input, &TableRef::new("public", "rows"), target, &memory, rtdb_keys::memory::stats_seed(), &cancel, |output| {
                normalize_pages(output, |page| {
                    reads.push(page);
                    Ok(batches[page].clone())
                }, &input, PageLimit::of_rows(target.row_group_rows))
            },
        )?;
        assert_eq!(reads, [2, 0, 3, 1, 3, 0, 2]);
        let metadata = MetadataFile::read_reader(normalized.metadata.open().unwrap())?;
        let Some(MetadataNode::RecencyBranch(cells)) = metadata.nodes().last() else { panic!() };
        assert!(cells.iter().map(|(time, _)| time.0).eq([-WIDTH, 0, WIDTH, 2 * WIDTH, 3 * WIDTH]));
        let mut data = ArrowFile::open(normalized.data.read_all().unwrap().into(), None)?;
        let mut actual = Vec::new();
        for page in 0..data.page_count() {
            for event in EventBatch::new(data.read_page(page)?)?.page_events()? {
                actual.push((cell_boundary(event.recency.unwrap(), WIDTH)?, event.iid, event.recency));
            }
        }
        expected.sort_unstable();
        assert_eq!(actual, expected);
        drop((batches, normalized));
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[test]
    fn historical_page_replay_funds_one_event_and_observes_cancellation_inside_a_large_leaf() -> Result<()> {
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_value::time::Interval;
        let rows: Vec<_> = (0..4096i64).rev().map(|time| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([0; 16]), system_from: Timestamp(time), valid_time: Interval::ALL,
            recency: Some(Timestamp(5000 + time)), operation: StoredOperation::DELETE,
        }).collect();
        let batch = rtdb_format::batch::build_event_batch(&rows, None, None)?;
        let mut leaf = Leaf::of(0, &[], &EventBatch::new(batch.clone())?.page_events()?)?;
        let batch = FundedBatch::admit_raw(batch, &MemoryBudget::new(8 << 20))?;
        let bound = super::super::input_io::page_events_bound(1)?;
        let memory = MemoryBudget::new(bound);
        let token = CancellationToken::new();
        let mut selected = Vec::new();
        let next = HistoricalPage::open(&batch, &leaf, &memory)?.visit_cell(Timestamp(6000), 10, &token, |event| {
            selected.push(event.recency.unwrap().0);
            Ok(())
        })?;
        assert!(selected.into_iter().eq((5991..=6000).rev()));
        assert_eq!(next, Some(Timestamp(6010)));
        let actual = leaf.recency.take();
        leaf.recency = Some((Timestamp(5001), Timestamp(9095)));
        assert!(HistoricalPage::open(&batch, &leaf, &memory)?.visit_cell(Timestamp(6000), 10, &token, |_| Ok(())).is_err());
        leaf.recency = actual;
        let mut seen = 0usize;
        HistoricalPage::open(&batch, &leaf, &memory)?.visit(&token, |_| Ok(true), |event| {
            assert_eq!(memory.used_bytes(), bound);
            assert_eq!(event.system_from, rows[seen].system_from);
            assert_eq!(event.recency, rows[seen].recency);
            seen += 1;
            Ok(())
        })?;
        assert_eq!(seen, rows.len());
        assert_eq!(memory.used_bytes(), 0);
        let short = MemoryBudget::new(bound - 1);
        assert!(HistoricalPage::open(&batch, &leaf, &short).err().unwrap().is_memory_exhausted());
        leaf.rows -= 1;
        assert!(HistoricalPage::open(&batch, &leaf, &memory).is_err());
        leaf.rows += 1;
        seen = 0;
        let error = HistoricalPage::open(&batch, &leaf, &memory)?.visit(&token, |_| Ok(true), |_| {
            seen += 1;
            token.cancel();
            Ok(())
        }).unwrap_err();
        assert_eq!(error.code, crate::closed().code);
        assert!(seen > 0 && seen < rows.len());
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[test]
    fn a_streaming_trie_releases_only_written_rows_and_never_admits_an_unfunded_row() -> Result<()> {
        use rtdb_format::event::{DeleteUnits, StoredEvent, StoredOperation};
        use rtdb_value::time::Interval;
        let rows = [1u8, 3, 5, 9, 17].map(|n| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([n; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: Some(Timestamp(20)),
            operation: StoredOperation::Delete(DeleteUnits::of([vec![n; usize::from(n)].as_slice()]).unwrap()),
        });
        let events = EventBatch::new(rtdb_format::batch::build_event_batch(&rows, None, None)?)?.page_events()?;
        let charge = |rows: &[PageEvent]| rows.iter().map(|row| row_bytes(row).unwrap() * 2).sum::<usize>();
        let memory = MemoryBudget::new(charge(&events));
        let mut trie = StreamingTrie::new(0, PageLimit::of_rows(8), &memory)?;
        for event in &events { trie.buffer(event.clone())?; }
        assert!(trie.buffer(events[0].clone()).unwrap_err().is_memory_exhausted());
        assert!(trie.discard_head(6).is_err());
        let mut start = 0;
        for count in [0, 1, 3, 1] {
            trie.discard_head(count)?;
            start += count;
            let left = &events[start..];
            assert_eq!(memory.used_bytes(), charge(left));
            assert_eq!(trie.bytes, left.iter().map(|row| row.stored_bytes().unwrap()).sum::<usize>());
            assert!(trie.rows.iter().map(|row| row.iid).eq(left.iter().map(|row| row.iid)));
        }
        trie.buffer(events[0].clone())?;
        assert_eq!(memory.used_bytes(), charge(&events[..1]));
        drop(trie);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[test]
    fn branch_children_borrow_whole_contiguous_runs_even_at_the_last_iid_digit() -> Result<()> {
        let mut leaves = [0, 0, 1, 3].map(|last| {
            let mut iid = [0u8; 16];
            iid[15] = last;
            Leaf { page: 0, first: Iid(iid), depth: 64, rows: 1, bytes: 42, recency: None }
        });
        for depth in 0..63 {
            let [all, b, c, d] = branch_groups(&leaves, depth)?;
            assert!(std::ptr::eq(all, leaves.as_slice()));
            assert!(b.is_empty() && c.is_empty() && d.is_empty());
        }
        let [a, b, c, d] = branch_groups(&leaves, 63)?;
        assert!(std::ptr::eq(a, &leaves[..2]));
        assert!(std::ptr::eq(b, &leaves[2..3]));
        assert!(c.is_empty());
        assert!(std::ptr::eq(d, &leaves[3..]));
        assert_eq!(measured(&leaves, 63)?, (4, 168, false));
        assert_eq!(measured(b, 64)?, (1, 42, true));
        assert!(branch_groups(&leaves, 64).is_err());
        leaves.swap(1, 2);
        assert!(branch_groups(&leaves, 63).is_err());
        leaves[0].bytes = usize::MAX;
        assert_eq!(measured(&leaves, 0)?.1, usize::MAX);
        leaves[0].rows = usize::MAX;
        assert!(measured(&leaves, 0).is_err());
        assert!(recency_range(&leaves).is_err());
        Ok(())
    }

    #[test]
    fn exclusive_ownership_requires_every_final_row() {
        use rtdb_storage_encoding::key_id::KeyId;
        let a = KeyId::of(b"a");
        let b = KeyId::of(b"b");
        for mixed in [vec![], vec![b], vec![a, b]] {
            let mut ownership = Ownership::Empty;
            ownership.observe(&[a]);
            ownership.observe(&[a]);
            assert!(matches!(ownership, Ownership::Pure(unit) if unit == a));
            ownership.observe(&mixed);
            ownership.observe(&[a]);
            assert!(matches!(ownership, Ownership::Shared));
        }
    }

    #[test]
    fn layout_keeps_the_legacy_upper_bound_without_a_representable_next_cell() {
        let near_max = Timestamp(Timestamp::MAX.0 - 1);
        assert_eq!(cell_width(32, near_max, near_max, 1).unwrap(), None);
        let exact_six_hour_boundary = Timestamp(6 * 3_600_000_000);
        assert_eq!(cell_width(32, exact_six_hour_boundary, exact_six_hour_boundary, 1).unwrap(), Some(6 * 3_600_000_000));
    }
}
