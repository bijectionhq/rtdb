use rtdb_format::run_index::RunIndexRef;
use rtdb_format::page_directory::PageDirectory;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use rtdb_columnar::OwnedBatch;
use rtdb_types::{MemoryBudget, MemoryReservation};
use rtdb_format::{data::{EventBatch, PageEvent}, ipc::ArrowFileWriter, metadata::MetadataBuilder};
use rtdb_types::{AnomalyKind, Iid, Result, StatsSeed, Timestamp};
use tokio_util::sync::CancellationToken;
use super::{MergeConfig, MergeOutput, MergePages, OutputSchema, disk_remaining, limit_writer, row_bytes};
use rtdb_fold::io::{open_input, read_page};
use rtdb_keys::storage::artefact_io::create_file;
use super::planner::bucket;

#[derive(Clone, Debug)]
pub(super) struct Leaf {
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

struct FinalWriter<'a> {
    data: ArrowFileWriter<File>,
    metadata: MetadataBuilder,
    schema: &'a OutputSchema,
    arrow_schema: arrow_schema::SchemaRef,
    memory: &'a Arc<MemoryBudget>,
    metadata_charges: Vec<Arc<MemoryReservation>>,
    cancellation: &'a CancellationToken,
    directory: &'a Path,
    disk_limit: u64,
}

impl FinalWriter<'_> {
    fn leaf<E: rtdb_format::data::EncodedEvent>(&mut self, events: &[E]) -> Result<usize> {
        if self.cancellation.is_cancelled() { return Err(crate::closed()); }
        let batch = self.schema.batch(events, self.memory)?;
        self.page(batch.batch())
    }

    fn page(&mut self, batch: &arrow_array::RecordBatch) -> Result<usize> {
        if self.cancellation.is_cancelled() { return Err(crate::closed()); }
        let (leaf, metadata_charge) = self.metadata.write_leaf_reserved(batch, self.memory)?;
        limit_writer(&mut self.data, self.directory, self.disk_limit)?;
        self.data.write_event_page(batch, self.memory)?;
        self.metadata_charges.push(metadata_charge);
        Ok(leaf)
    }

    fn write_ranges(&mut self, sources: &[(&EventBatch, Range<usize>)]) -> Result<usize> {
        if sources.iter().all(|(page, _)| page.arrow().schema_ref() == &self.arrow_schema) {
            match rtdb_format::data::copy_spill_event_ranges(sources, self.memory) {
                Ok(Some(batch)) => return self.page(batch.batch()),
                Ok(None) => {}
                Err(error) if error.is(AnomalyKind::ResourceExhausted) => {}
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

    fn tree(&mut self, read: &mut impl FnMut(usize) -> Result<OwnedBatch>, leaves: &[Leaf], depth: usize, page_size: usize) -> Result<usize> {
        if self.cancellation.is_cancelled() { return Err(crate::closed()); }
        if leaves.is_empty() { return self.metadata.write_nil(); }
        let total = leaves.iter().try_fold(0usize, |total, leaf| total.checked_add(leaf.rows).ok_or_else(|| crate::invalid("Page tree row count overflow")))?;
        if let [leaf] = leaves && leaf.rows > 0 && leaf.rows <= page_size {
            let page = read(leaf.page)?;
            if page.batch().num_rows() != leaf.rows { return Err(crate::invalid("Merge page row count differs from its page tree")); }
            if page.batch().schema() == self.arrow_schema { return self.page(page.batch()); }
            let _descriptors = self.memory.reserve(rtdb_format::ipc::schema_translation_bound(&self.arrow_schema)?)?;
            if let Some(restored) = rtdb_format::ipc::restore_spill_page_schema(page.batch(), &self.arrow_schema)? {
                return self.page(&restored);
            }
            drop(_descriptors);
            let _charge = self.memory.reserve(super::decoded_bound(page.batch())?)?;
            let page = EventBatch::new(page.batch().clone())?;
            return self.write_ranges(&[(&page, 0..leaf.rows)]);
        }
        if (leaves.len() == 1 && leaves[0].path.len() == depth) || total <= page_size {
            let mut pages = Vec::with_capacity(leaves.len());
            let mut charges = Vec::with_capacity(leaves.len());
            for leaf in leaves {
                let page = read(leaf.page)?;
                if page.batch().num_rows() != leaf.rows { return Err(crate::invalid("Merge page row count differs from its page tree")); }
                charges.push(self.memory.reserve(super::decoded_bound(page.batch())?)?);
                let restored = if page.batch().schema_ref() == &self.arrow_schema {
                    None
                } else {
                    rtdb_format::ipc::restore_spill_page_schema(page.batch(), &self.arrow_schema)?
                };
                pages.push(EventBatch::new(restored.unwrap_or_else(|| page.batch().clone()))?);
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

fn page_events(batch: &OwnedBatch, leaf: &Leaf, memory: &Arc<MemoryBudget>) -> Result<(Vec<PageEvent>, Arc<MemoryReservation>)> {
    let charge = memory.reserve(super::decoded_bound(batch.batch())?)?;
    let events = EventBatch::new(batch.batch().clone())?.page_events()?;
    if events.len() != leaf.rows { return Err(crate::invalid("Merge page row count differs from its page tree")); }
    Ok((events, charge))
}

struct Level { depth: usize, current: usize, children: [Option<usize>; 4] }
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
        let recent = self.rows[..count].iter().filter_map(|event| event.recency).max().ok_or_else(|| crate::invalid("Entity recency page has no recency"))?;
        let index = output.leaf(&self.rows[..count])?;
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
            parent.children[parent.current] = Some(node);
        }
        Ok(())
    }

    fn split(&mut self, output: &mut FinalWriter<'_>) -> Result<()> {
        if matches!(self.open, Open::Entity(_)) { return self.entity_page(self.page_size, output); }
        let first = self.rows[0].iid;
        let last = self.rows.last().ok_or_else(|| crate::invalid("Cannot split empty IID page"))?.iid;
        if first == last {
            self.open = Open::Entity(Vec::new());
            return self.entity_page(self.page_size, output);
        }
        let depth = self.next_depth();
        if depth >= 64 { return Err(crate::invalid("Distinct IIDs exceed trie depth")); }
        let mut level = Level { depth, current: usize::from(bucket(last, depth)), children: [None; 4] };
        let mut start = 0;
        while usize::from(bucket(self.rows[start].iid, depth)) != level.current {
            let part = bucket(self.rows[start].iid, depth);
            let end = start + self.rows[start..].partition_point(|event| bucket(event.iid, depth) == part);
            level.children[usize::from(part)] = Some(output.leaf(&self.rows[start..end])?);
            start = end;
        }
        self.spine.push(level);
        self.discard_head(start);
        Ok(())
    }

    fn separate_entity(&mut self, iid: Iid, output: &mut FinalWriter<'_>) -> Result<()> {
        let previous = self.rows[0].iid;
        let mut depth = self.next_depth();
        while depth < 64 && bucket(previous, depth) == bucket(iid, depth) {
            self.spine.push(Level { depth, current: usize::from(bucket(iid, depth)), children: [None; 4] });
            depth += 1;
        }
        if depth == 64 { return Err(crate::invalid("Cannot separate equal IIDs")); }
        let mut level = Level { depth, current: usize::from(bucket(iid, depth)), children: [None; 4] };
        level.children[usize::from(bucket(previous, depth))] = Some(self.close_open(output)?);
        self.spine.push(level);
        Ok(())
    }

    fn add(&mut self, event: PageEvent, output: &mut FinalWriter<'_>) -> Result<()> {
        if let Some(index) = self.spine.iter().position(|level| usize::from(bucket(event.iid, level.depth)) != level.current) {
            let child = self.close_open(output)?;
            let level = self.spine.last_mut().ok_or_else(|| crate::invalid("Missing IID trie level"))?;
            level.children[level.current] = Some(child);
            self.pop_to(index + 1, output)?;
            self.spine[index].current = usize::from(bucket(event.iid, self.spine[index].depth));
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
        level.children[level.current] = Some(root);
        self.pop_to(1, output)?;
        output.metadata.write_iid_branch(self.spine[0].children)
    }
}

pub(super) fn normalize(input: &MergeOutput, config: &MergeConfig, memory: &Arc<MemoryBudget>, seed: StatsSeed,
    data_path: &Path, meta_path: &Path, cancellation: &CancellationToken) -> Result<(u64, rtdb_format::log::proto::publication::Summary, RunIndexRef)> {
    if cancellation.is_cancelled() { return Err(crate::closed()); }
    match &input.pages {
        MergePages::Retained(retained) => normalize_to_files(&input.schema, config, memory, seed, data_path, meta_path, cancellation, |output| {
            let read = |page: usize| retained.batches.get(page).cloned().ok_or_else(|| crate::invalid("Retained merge page is missing"));
            normalize_pages(output, read, input, config.page_size)
        }),
        MergePages::Spilled => {
            let (mut reader, _reader_charge) = open_input(File::open(&input.path).map_err(crate::invalid)?, memory)?;
            normalize_to_files(&input.schema, config, memory, seed, data_path, meta_path, cancellation, |output| {
                normalize_pages(output, |page| read_page(&mut reader, page, memory), input, config.page_size)
            })
        }
        _ => Err(crate::invalid("Merge pages are not ready for normalization")),
    }
}

fn normalize_to_files(schema: &OutputSchema, config: &MergeConfig, memory: &Arc<MemoryBudget>, seed: StatsSeed, data_path: &Path,
    meta_path: &Path, cancellation: &CancellationToken, pages: impl FnOnce(&mut FinalWriter<'_>) -> Result<()>,
) -> Result<(u64, rtdb_format::log::proto::publication::Summary, RunIndexRef)> {
    let directory = data_path.parent().ok_or_else(|| crate::invalid("Output path has no parent"))?;
    let arrow_schema = schema.schema()?;
    let mut output = FinalWriter { data: ArrowFileWriter::new_bounded_reserved(create_file(data_path)?, &arrow_schema, disk_remaining(directory, config.temporary_byte_limit)?, memory)?, metadata: MetadataBuilder::new(schema.recency, true, seed).sketching(), schema, arrow_schema, memory, metadata_charges: Vec::new(), cancellation, directory, disk_limit: config.temporary_byte_limit };
    pages(&mut output)?;
    limit_writer(&mut output.data, directory, config.temporary_byte_limit)?;
    let mut data = output.data.finish()?;
    let directory_pages = PageDirectory::capture(&mut data, memory)?;
    let size = directory_pages.file_size();
    let serialization = output.metadata.serialization_bound()?.checked_add(directory_pages.serialization_bound()?)
        .ok_or_else(|| crate::invalid("Compaction metadata allocation exceeds addressable memory"))?;
    let _metadata_serialization = memory.reserve(serialization)?;
    let iids = output.metadata.iid_prefixes();
    let custody = output.metadata.custody();
    let (metadata, details) = output.metadata.finish()?;
    let summary = rtdb_format::log::proto::publication::Summary { metadata: Some(details), ..Default::default() }
        .with_iid_prefixes(iids).with_custody(&custody);
    let remaining = disk_remaining(directory, config.temporary_byte_limit)?;
    let (file, temporary) = tempfile::NamedTempFile::new_in(directory).map_err(crate::invalid)?.into_parts();
    let mut sink = MetadataSink { file: BufWriter::with_capacity(8 * 1024, file), remaining, exhausted: false };
    let written = metadata.write_run_index(&directory_pages, &mut sink).map(|(_, run_index)| run_index);
    let run_index = match written {
        Ok(run_index) => run_index,
        Err(_) if sink.exhausted => return Err(crate::invalid("Compaction temporary disk budget exceeded")),
        Err(error) => return Err(error),
    };
    sink.flush().map_err(crate::invalid)?;
    drop(sink);
    temporary.persist_noclobber(meta_path).map_err(crate::invalid)?;
    Ok((size, summary, run_index))
}

struct MetadataSink {
    file: BufWriter<File>,
    remaining: u64,
    exhausted: bool,
}

impl Write for MetadataSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.remaining {
            self.exhausted = true;
            return Err(io::Error::other("Compaction temporary disk budget exceeded"));
        }
        let count = self.file.write(bytes)?;
        self.remaining -= count as u64;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> { self.file.flush() }
}

fn normalize_pages(
    output: &mut FinalWriter<'_>, mut read: impl FnMut(usize) -> Result<OwnedBatch>, input: &MergeOutput, page_size: usize,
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
            let mut cells: BTreeMap<Timestamp, StreamingTrie> = BTreeMap::new();
            for leaf in &input.leaves {
                let (events, _charge) = page_events(&read(leaf.page)?, leaf, output.memory)?;
                for event in events {
                    let boundary = cell_boundary(event.recency.ok_or_else(|| crate::invalid("Historical row has no recency"))?, width)?;
                    cells.entry(boundary).or_insert_with(|| StreamingTrie::new(part.len(), page_size)).add(event, output)?;
                }
            }
            let children = cells.into_iter().map(|(boundary, trie)| Ok((boundary, trie.finish(output)?))).collect::<Result<_>>()?;
            let mut child = output.metadata.write_recency_branch(children)?;
            for bucket in part.iter().rev() {
                let mut children = [None; 4]; children[usize::from(*bucket)] = Some(child);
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
    fn layout_keeps_the_legacy_upper_bound_without_a_representable_next_cell() {
        let near_max = Timestamp(Timestamp::MAX.0 - 1);
        assert_eq!(cell_width(32, near_max, near_max, 1).unwrap(), None);
        let exact_six_hour_boundary = Timestamp(6 * 3_600_000_000);
        assert_eq!(cell_width(32, exact_six_hour_boundary, exact_six_hour_boundary, 1).unwrap(), Some(6 * 3_600_000_000));
    }
}
