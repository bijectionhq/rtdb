use rtdb_format::run_index::RunIndexRef;
use rtdb_format::page_directory::PageDirectory;
use rtdb_format::zone_map::{IndexedPage, IndexedZoneMaps, PageDirectoryZoneMaps, PageZoneMapBuilder, derive_zone_map_salt};
use std::io::BufWriter;
use std::ops::Range;
use std::sync::Arc;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{
    DataFormat,
    batch::EventBatch,
    event::PageEvent,
    ipc::ArrowFileWriter,
    metadata::MetadataBuilder,
    parquet::ParquetEventWriter,
};
use rtdb_catalog::SegmentUnits;
use rtdb_value::{error::{BusyKind, Kind, Result}, id::{Iid, StatsSeed, TableRef}, time::EventOp, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use crate::compact::cold_tier::ColdTarget;
use super::{MergeOutput, MergePages, OutputSchema, row_bytes};
#[cfg(test)]
use super::MergeConfig;
use rtdb_catalog::io::{open_input, read_page};
use rtdb_scratch::{ScratchFile as SpilledFile, ScratchWriter as SpillWriter};
use super::planner::bucket;

#[derive(Clone, Debug)]
pub(crate) struct Leaf {
    pub page: usize,
    pub path: Vec<u8>,
    pub rows: usize,
    pub min_recency: Option<Timestamp>,
    pub max_recency: Option<Timestamp>,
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
    Arrow(ArrowFileWriter<SpillWriter>),
    Parquet(ParquetEventWriter<SpillWriter>),
}

impl EventFileWriter {
    fn new_for_target(
        target: ColdTarget,
        sink: SpillWriter,
        schema: &arrow_schema::Schema,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        match target.format {
            DataFormat::ArrowIpc => Ok(Self::Arrow(ArrowFileWriter::new_reserved_sink(sink, schema, memory)?)),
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
            Self::Arrow(_) => DataFormat::ArrowIpc,
            Self::Parquet(_) => DataFormat::Parquet,
        }
    }

    fn write_event_page(&mut self, batch: &arrow_array::RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        match self {
            Self::Arrow(writer) => writer.write_event_page(batch, memory),
            Self::Parquet(writer) => writer.write_event_page(batch, memory),
        }
    }

    fn finish(self) -> Result<SpillWriter> {
        match self {
            Self::Arrow(writer) => writer.finish(),
            Self::Parquet(writer) => writer.finish(),
        }
    }
}

#[derive(Default)]
enum Ownership {
    #[default]
    Empty,
    Pure(rtdb_value::unit_digest::UnitDigest),
    Shared,
}

impl Ownership {
    fn observe(&mut self, units: &[rtdb_value::unit_digest::UnitDigest]) {
        *self = match (&*self, units) {
            (Self::Empty, [unit]) => Self::Pure(*unit),
            (Self::Pure(previous), [unit]) if previous == unit => Self::Pure(*unit),
            _ => Self::Shared,
        };
    }
}

struct FinalWriter<'a> {
    ownership: Ownership,
    data: EventFileWriter,
    metadata: MetadataBuilder,
    units: SegmentUnits,
    table: &'a TableRef,
    label_column: Option<&'a str>,
    zone_map_salt: [u8; 32],
    zone_maps: Vec<IndexedPage>,
    earliest_retry_horizon: Option<Timestamp>,
    may_hold_erase: bool,
    schema: &'a OutputSchema,
    arrow_schema: arrow_schema::SchemaRef,
    memory: &'a Arc<MemoryBudget>,
    metadata_charges: Vec<Arc<MemoryReservation>>,
    cancellation: &'a CancellationToken,
}

impl FinalWriter<'_> {
    fn leaf<E: rtdb_format::event::EncodedEvent>(&mut self, events: &[E]) -> Result<usize> {
        if self.cancellation.is_cancelled() { return Err(crate::closed()); }
        let batch = self.schema.batch(events, self.memory)?;
        self.page(batch.as_record_batch())
    }

    fn page(&mut self, batch: &arrow_array::RecordBatch) -> Result<usize> {
        if self.cancellation.is_cancelled() { return Err(crate::closed()); }
        self.units.observe_page(batch, self.memory)?;
        let events = EventBatch::new(batch.clone())?;
        let is_receipts = *self.table == rtdb_fold_core::temporal::time_map::receipts_table();
        let mut zm_builder = PageZoneMapBuilder::new(&self.zone_map_salt);
        for row in 0..events.len() {
            let event = events.borrow_event(row)?;
            self.may_hold_erase |= events.header(row)?.op == EventOp::Erase;
            if is_receipts {
                let horizon = rtdb_fold_persisted::live::receipt_horizon(&event)?;
                self.earliest_retry_horizon = rtdb_value::retry_identity::earlier_horizon(self.earliest_retry_horizon, horizon);
            }
            let units = rtdb_catalog::erasure_units_of(self.table, &event, self.memory)?;
            self.ownership.observe(&units);
            zm_builder.observe_event_ref_with_units(&event, self.label_column, &units);
        }
        self.zone_maps.push(zm_builder.finish_indexed());
        let (leaf, metadata_charge) = self.metadata.write_leaf_reserved(batch, self.memory)?;
        self.data.write_event_page(batch, self.memory)?;
        self.metadata_charges.push(metadata_charge);
        Ok(leaf)
    }

    fn write_ranges(&mut self, sources: &[(&EventBatch, Range<usize>)]) -> Result<usize> {
        if sources.iter().all(|(page, _)| page.arrow().schema_ref() == &self.arrow_schema) {
            match rtdb_format::batch::copy_spill_event_ranges(sources, self.memory) {
                Ok(Some(batch)) => return self.page(batch.as_record_batch()),
                Ok(None) => {}
                Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => {}
                Err(error) => return Err(error),
            }
        }
        let events = sources.iter().flat_map(|(page, rows)| rows.clone().map(|row| page.borrow_event(row)))
            .collect::<Result<Vec<_>>>()?;
        self.leaf(&events)
    }

    fn split_page(&mut self, page: &EventBatch, rows: Range<usize>, depth: usize, page_size: usize) -> Result<usize> {
        if rows.is_empty() { return self.metadata.write_nil(); }
        if rows.len() <= page_size || depth == 64 || page.iid(rows.start)? == page.iid(rows.end - 1)? {
            return self.write_ranges(&[(page, rows)]);
        }
        let mut children = [None; 4];
        let mut start = rows.start;
        for (part, child) in children.iter_mut().enumerate() {
            let (mut end, mut hi) = (start, rows.end);
            while end < hi {
                let middle = end + (hi - end) / 2;
                if usize::from(bucket(page.iid(middle)?, depth)) <= part { end = middle + 1; } else { hi = middle; }
            }
            if start < end { *child = Some(self.split_page(page, start..end, depth + 1, page_size)?); }
            start = end;
        }
        self.metadata.write_iid_branch(children)
    }

    fn tree(&mut self, read: &mut impl FnMut(usize) -> Result<FundedBatch>, leaves: &[Leaf], depth: usize, page_size: usize) -> Result<usize> {
        if self.cancellation.is_cancelled() { return Err(crate::closed()); }
        if leaves.is_empty() { return self.metadata.write_nil(); }
        let total = leaves.iter().try_fold(0usize, |total, leaf| total.checked_add(leaf.rows).ok_or_else(|| crate::invalid("Page tree row count overflow")))?;
        if let [leaf] = leaves && leaf.rows > 0 && leaf.rows <= page_size {
            let page = read(leaf.page)?;
            if page.as_record_batch().num_rows() != leaf.rows { return Err(crate::invalid("Merge page row count differs from its page tree")); }
            if page.as_record_batch().schema() == self.arrow_schema { return self.page(page.as_record_batch()); }
            let _descriptors = self.memory.reserve(rtdb_columnar::ipc::schema_translation_bound(&self.arrow_schema)?)?;
            if let Some(restored) = rtdb_format::ipc::restore_spill_page_schema(page.as_record_batch(), &self.arrow_schema)? {
                return self.page(&restored);
            }
            drop(_descriptors);
            let _charge = self.memory.reserve(super::decoded_bound(page.as_record_batch())?)?;
            let page = EventBatch::new(page.as_record_batch().clone())?;
            return self.write_ranges(&[(&page, 0..leaf.rows)]);
        }
        if matches!(leaves, [leaf] if leaf.path.len() == depth) || total <= page_size {
            let mut pages = Vec::with_capacity(leaves.len());
            let mut charges = Vec::with_capacity(leaves.len());
            for leaf in leaves {
                let page = read(leaf.page)?;
                if page.as_record_batch().num_rows() != leaf.rows { return Err(crate::invalid("Merge page row count differs from its page tree")); }
                charges.push(self.memory.reserve(super::decoded_bound(page.as_record_batch())?)?);
                let restored = if page.as_record_batch().schema_ref() == &self.arrow_schema {
                    None
                } else {
                    rtdb_format::ipc::restore_spill_page_schema(page.as_record_batch(), &self.arrow_schema)?
                };
                pages.push(EventBatch::new(restored.unwrap_or_else(|| page.as_record_batch().clone()))?);
            }
            if total == 0 { return self.metadata.write_nil(); }
            if let [page] = pages.as_slice() {
                return self.split_page(page, 0..total, depth, page_size);
            }
            let sources = pages.iter().map(|page| (page, 0..page.len())).collect::<Vec<_>>();
            return self.write_ranges(&sources);
        }
        if depth >= 64 { return Err(crate::invalid("Page tree exceeds IID width")); }
        let mut children = [None; 4];
        for (part, child) in children.iter_mut().enumerate() {
            let matching: Vec<_> = leaves.iter().filter(|leaf| leaf.path.get(depth) == Some(&(part as u8))).cloned().collect();
            if !matching.is_empty() { *child = Some(self.tree(read, &matching, depth + 1, page_size)?); }
        }
        self.metadata.write_iid_branch(children)
    }
}

fn page_events(batch: &FundedBatch, leaf: &Leaf, memory: &Arc<MemoryBudget>) -> Result<(Vec<PageEvent>, Arc<MemoryReservation>)> {
    let charge = memory.reserve(super::decoded_bound(batch.as_record_batch())?)?;
    let events = EventBatch::new(batch.as_record_batch().clone())?.page_events()?;
    if events.len() != leaf.rows { return Err(crate::invalid("Merge page row count differs from its page tree")); }
    Ok((events, charge))
}

struct Level { depth: usize, current: usize, children: [Option<usize>; 4] }

/// Puts `node` under `bucket` of an IID branch.
fn place(children: &mut [Option<usize>; 4], bucket: usize, node: usize) -> Result<()> {
    *children.get_mut(bucket).ok_or_else(|| crate::invalid("An IID branch has four buckets"))? = Some(node);
    Ok(())
}

enum Open { Rows, Entity(Vec<(Timestamp, usize)>) }
struct StreamingTrie {
    spine: Vec<Level>,
    open: Open,
    rows: Vec<PageEvent>,
    charges: Vec<Arc<MemoryReservation>>,
    start_depth: usize,
    page_size: usize,
}

impl StreamingTrie {
    fn new(start_depth: usize, page_size: usize) -> Self { Self { spine: Vec::new(), open: Open::Rows, rows: Vec::new(), charges: Vec::new(), start_depth, page_size } }
    fn next_depth(&self) -> usize { self.spine.last().map_or(self.start_depth, |level| level.depth + 1) }
    fn discard_head(&mut self, count: usize) { self.rows.drain(..count); self.charges.drain(..count); }

    fn entity_page(&mut self, count: usize, output: &mut FinalWriter<'_>) -> Result<()> {
        let page = self.rows.get(..count).ok_or_else(|| crate::invalid("Entity page is longer than its rows"))?;
        let recent = page.iter().filter_map(|event| event.recency).max().ok_or_else(|| crate::invalid("Entity recency page has no recency"))?;
        let index = output.leaf(page)?;
        let Open::Entity(pages) = &mut self.open else { return Err(crate::invalid("Entity page has no entity state")); };
        pages.push((recent, index));
        self.discard_head(count);
        Ok(())
    }

    fn close_open(&mut self, output: &mut FinalWriter<'_>) -> Result<usize> {
        if matches!(self.open, Open::Entity(_)) {
            self.entity_page(self.rows.len(), output)?;
            let Open::Entity(mut pages) = std::mem::replace(&mut self.open, Open::Rows) else { return Err(crate::invalid("Entity state disappeared")); };
            pages.sort_by_key(|page| page.0);
            output.metadata.write_recency_branch(pages)
        } else {
            let index = output.leaf(&self.rows)?;
            self.rows.clear(); self.charges.clear();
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
        if matches!(self.open, Open::Entity(_)) { return self.entity_page(self.page_size, output); }
        let (Some(first), Some(last)) = (self.rows.first(), self.rows.last()) else { return Err(crate::invalid("Cannot split empty IID page")); };
        let (first, last) = (first.iid, last.iid);
        if first == last {
            self.open = Open::Entity(Vec::new());
            return self.entity_page(self.page_size, output);
        }
        let depth = self.next_depth();
        if depth >= 64 { return Err(crate::invalid("Distinct IIDs exceed trie depth")); }
        let mut level = Level { depth, current: usize::from(bucket(last, depth)), children: [None; 4] };
        let mut rest = self.rows.as_slice();
        while let Some(part) = rest.first().map(|row| bucket(row.iid, depth)).filter(|part| usize::from(*part) != level.current) {
            let (page, after) = rest.split_at(rest.partition_point(|event| bucket(event.iid, depth) == part));
            place(&mut level.children, usize::from(part), output.leaf(page)?)?;
            rest = after;
        }
        let closed = self.rows.len() - rest.len();
        self.spine.push(level);
        self.discard_head(closed);
        Ok(())
    }

    fn separate_entity(&mut self, iid: Iid, output: &mut FinalWriter<'_>) -> Result<()> {
        let previous = self.rows.first().ok_or_else(|| crate::invalid("Entity page has no rows"))?.iid;
        let mut depth = self.next_depth();
        while depth < 64 && bucket(previous, depth) == bucket(iid, depth) {
            self.spine.push(Level { depth, current: usize::from(bucket(iid, depth)), children: [None; 4] });
            depth += 1;
        }
        if depth == 64 { return Err(crate::invalid("Cannot separate equal IIDs")); }
        let mut level = Level { depth, current: usize::from(bucket(iid, depth)), children: [None; 4] };
        place(&mut level.children, usize::from(bucket(previous, depth)), self.close_open(output)?)?;
        self.spine.push(level);
        Ok(())
    }

    fn add(&mut self, event: PageEvent, output: &mut FinalWriter<'_>) -> Result<()> {
        if let Some(index) = self.spine.iter().position(|level| usize::from(bucket(event.iid, level.depth)) != level.current) {
            let child = self.close_open(output)?;
            let level = self.spine.last_mut().ok_or_else(|| crate::invalid("Missing IID trie level"))?;
            place(&mut level.children, level.current, child)?;
            self.pop_to(index + 1, output)?;
            let level = self.spine.last_mut().ok_or_else(|| crate::invalid("Missing IID trie level"))?;
            level.current = usize::from(bucket(event.iid, level.depth));
        } else if matches!(self.open, Open::Entity(_)) && self.rows.first().is_some_and(|row| row.iid != event.iid) {
            self.separate_entity(event.iid, output)?;
        }
        self.charges.push(output.memory.reserve(row_bytes(&event)?.checked_mul(2).ok_or_else(|| crate::invalid("Streaming row allocation overflow"))?)?);
        self.rows.push(event);
        while self.rows.len() > self.page_size { self.split(output)?; }
        Ok(())
    }

    fn finish(mut self, output: &mut FinalWriter<'_>) -> Result<usize> {
        if self.rows.is_empty() && self.spine.is_empty() { return output.metadata.write_nil(); }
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
    pub(crate) compartment: Option<rtdb_value::unit_digest::UnitDigest>,
    pub(crate) data: SpilledFile,
    pub(crate) format: DataFormat,
    pub(crate) metadata: SpilledFile,
    pub(crate) summary: rtdb_catalog::proto::publication::Summary,
    pub(crate) run_index: Option<RunIndexRef>,
    #[allow(dead_code)]
    pub(crate) zone_maps: PageDirectoryZoneMaps,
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
    if cancellation.is_cancelled() { return Err(crate::closed()); }
    let page_size = target.row_group_rows.max(1);
    match &input.pages {
        MergePages::Retained(retained) => normalize_to_files(input, table, target, memory, seed, cancellation, |output| {
            let read = |page: usize| retained.batches.get(page).cloned().ok_or_else(|| crate::invalid("Retained merge page is missing"));
            normalize_pages(output, read, input, page_size)
        }),
        MergePages::Spilled(file) => {
            let (mut reader, _reader_charge) = open_input(file.open().map_err(crate::invalid)?, memory)?;
            normalize_to_files(input, table, target, memory, seed, cancellation, |output| {
                normalize_pages(output, |page| read_page(&mut reader, page, memory), input, page_size)
            })
        }
        _ => Err(crate::invalid("Merge pages are not ready for normalization")),
    }
}

fn normalize_to_files(input: &MergeOutput, table: &TableRef, target: ColdTarget, memory: &Arc<MemoryBudget>, seed: StatsSeed,
    cancellation: &CancellationToken, pages: impl FnOnce(&mut FinalWriter<'_>) -> Result<()>,
) -> Result<Normalized> {
    let schema = &input.schema;
    let arrow_schema = schema.schema()?;
    let sink = input.spill.create().map_err(crate::invalid)?;
    let unit_salt = input.unit_salt.unwrap_or_else(|| deterministic_unit_salt(seed, table, input.recency));
    let zone_map_salt = derive_zone_map_salt(&unit_salt);
    let mut output = FinalWriter {
        ownership: Ownership::Empty,
        data: EventFileWriter::new_for_target(target, sink, &arrow_schema, memory)?,
        metadata: MetadataBuilder::new(schema.recency, true, seed).sketching(),
        units: SegmentUnits::for_table(table),
        table,
        label_column: input.label_column.as_deref(),
        zone_map_salt,
        zone_maps: Vec::new(),
        earliest_retry_horizon: None,
        may_hold_erase: false,
        schema, arrow_schema, memory, metadata_charges: Vec::new(), cancellation,
    };
    pages(&mut output)?;
    let format = output.data.format();
    let data = output.data.finish()?.finish().map_err(crate::invalid)?;
    let indexed = IndexedZoneMaps::from_indexed(output.zone_map_salt, output.zone_maps)?;
    let zone_maps = indexed.maps().clone();
    output.metadata.require_placed(&input.part)?;
    let iids = output.metadata.iid_prefixes();
    let (metadata, run_index, mut details) = match format {
        DataFormat::ArrowIpc => {
            let directory_pages = PageDirectory::capture(&mut data.open().map_err(crate::invalid)?, memory)?
                .with_zone_maps(indexed)?;
            let serialization = output.metadata.serialization_bound()?.checked_add(directory_pages.serialization_bound()?)
                .ok_or_else(|| crate::invalid("Compaction metadata allocation exceeds addressable memory"))?;
            let _metadata_serialization = memory.reserve(serialization)?;
            let (metadata_file, details) = output.metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
            let sink = input.spill.create().map_err(crate::invalid)?;
            let (sink, run_index) = metadata_file.write_run_index(&directory_pages, BufWriter::with_capacity(8 * 1024, sink))?;
            let metadata = sink.into_inner().map_err(crate::invalid)?.finish().map_err(crate::invalid)?;
            (metadata, Some(run_index), details)
        }
        DataFormat::Parquet => {
            let _metadata_serialization = memory.reserve(output.metadata.serialization_bound()?)?;
            let (metadata_file, details) = output.metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
            let sink = input.spill.create().map_err(crate::invalid)?;
            let sink = metadata_file.write_to(BufWriter::with_capacity(8 * 1024, sink))?;
            let metadata = sink.into_inner().map_err(crate::invalid)?.finish().map_err(crate::invalid)?;
            (metadata, None, details)
        }
    };
    details.record_format(format);
    let summary = rtdb_catalog::proto::publication::Summary {
        metadata: Some(details),
        earliest_retry_horizon: output.earliest_retry_horizon.map(|time| time.0),
        // The catalog admits a row left out behind an erase only where an input records one, or an erase patched a page.
        may_hold_erase: Some(output.may_hold_erase),
        ..Default::default()
    }
    .with_iid_prefixes(iids);
    let evidence = output.units.finish()?;
    Ok(Normalized {
        compartment: match output.ownership {
            Ownership::Pure(unit) if matches!(format, DataFormat::Parquet) => Some(unit),
            _ => None,
        },
        data,
        format,
        metadata,
        summary,
        run_index,
        zone_maps,
        unit_filter: evidence.filter,
        unit_set: evidence.set,
    })
}

fn deterministic_unit_salt(seed: StatsSeed, table: &TableRef, recency: Option<rtdb_value::calendar::CivilDate>) -> [u8; 32] {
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
    output: &mut FinalWriter<'_>, mut read: impl FnMut(usize) -> Result<FundedBatch>, input: &MergeOutput, page_size: usize,
) -> Result<()> {
    if !input.schema.recency {
        output.tree(&mut read, &input.leaves, 0, page_size)?;
    } else if input.leaves.is_empty() { output.metadata.write_nil()?; }
    else {
        let minimum = input.leaves.iter().filter_map(|leaf| leaf.min_recency).min().ok_or_else(|| crate::invalid("Historical spill has no recency range"))?;
        let maximum = input.leaves.iter().filter_map(|leaf| leaf.max_recency).max().ok_or_else(|| crate::invalid("Historical spill has no recency range"))?;
        let rows = input.leaves.iter().try_fold(0usize, |rows, leaf| rows.checked_add(leaf.rows).ok_or_else(|| crate::invalid("Historical row count overflow")))?;
        let width = cell_width(rows, minimum, maximum, page_size)?;
        let part = input.part.as_slice();
        if let Some(width) = width {
            // Replay only pages that can reach the current cell. One trie owns buffered rows at a time,
            // even if the partition spans a year and every recency cell has an open leaf.
            let mut children = Vec::new();
            let mut next = Some(cell_boundary(minimum, width)?);
            while let Some(boundary) = next.take() {
                let mut trie = StreamingTrie::new(part.len(), page_size);
                for leaf in &input.leaves {
                    if output.cancellation.is_cancelled() { return Err(crate::closed()); }
                    let (Some(lower), Some(upper)) = (leaf.min_recency, leaf.max_recency)
                        else { return Err(crate::invalid("Historical spill has no leaf recency bounds")); };
                    if cell_boundary(upper, width)? < boundary { continue; }
                    let first = cell_boundary(lower, width)?;
                    if first > boundary {
                        next = Some(next.map_or(first, |previous| previous.min(first)));
                        continue;
                    }
                    let (events, _charge) = page_events(&read(leaf.page)?, leaf, output.memory)?;
                    for event in events {
                        let cell = cell_boundary(event.recency.ok_or_else(|| crate::invalid("Historical row has no recency"))?, width)?;
                        if cell == boundary {
                            trie.add(event, output)?;
                        } else if cell > boundary {
                            next = Some(next.map_or(cell, |previous| previous.min(cell)));
                        }
                    }
                }
                children.push((boundary, trie.finish(output)?));
            }
            let mut child = output.metadata.write_recency_branch(children)?;
            for bucket in part.iter().rev() {
                let mut children = [None; 4]; place(&mut children, usize::from(*bucket), child)?;
                child = output.metadata.write_iid_branch(children)?;
            }
        } else {
            let mut trie = StreamingTrie::new(0, page_size);
            for leaf in &input.leaves {
                let (events, _charge) = page_events(&read(leaf.page)?, leaf, output.memory)?;
                for event in events { trie.add(event, output)?; }
            }
            trie.finish(output)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod recency_cell_tests {
    use super::*;

    #[test]
    fn exclusive_ownership_requires_every_final_row() {
        use rtdb_value::unit_digest::UnitDigest;
        let a = UnitDigest::of(b"a");
        let b = UnitDigest::of(b"b");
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
