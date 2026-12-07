use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
#[cfg(test)]
use std::{fs::File, io::{Read, Seek, SeekFrom}};
use std::sync::Arc;

use arrow_array::{Array, FixedSizeBinaryArray, RecordBatch, StructArray, UInt32Array, cast::AsArray, types::{Int32Type, Int64Type, UInt32Type}};
use arrow_buffer::{Buffer, MutableBuffer};
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{time::{EventHeader, Interval}, id::Iid, error::Result, timestamp::Timestamp}, rtdb_budget::{credit::Credit, memory::{MemoryBudget, MemoryReservation}}};
use sha2::{Digest, Sha256};
use crate::rank_windows::{document_range, window_of};
use crate::term_directory::TermSummaries;

use super::{LOGICAL_FORMAT_VERSION, PACKED_FORMAT_VERSION, TREE_FORMAT_VERSION, TextRevision, artefact_digest, corrupt, fault, layout::{PageRef, RootSpan, Table, Writer, item_of, list, table},
    page_tree::{self, Child, DecodedChild, DirectoryRef, PageCache, PageKind, PageOwner, PageSource, TreeReader, inline_routes, read_inline_routes, read_root, root_table, write_directory}, paged::PostingPlan, rank_tree};

#[cfg(test)]
use super::layout::FooterLocator;

pub(super) const POSTING: u8 = 0;
pub(super) const TERM: u8 = 1;
pub(super) const DOCUMENT: u8 = 2;
pub(super) const VISIBILITY: u8 = 3;
pub(super) const PAGE_ROWS: u8 = 4;
const ERASES: u8 = 5;
const TERM_ROWS: usize = 32;
pub(super) const DOCUMENT_ROWS: usize = 256;
const EVENT_ROWS: usize = 1024;
pub(crate) const MAX_ROOT_BYTES: u64 = 64 * 1024;
const SYNOPSIS_BYTES: usize = 512;

fn page_kind(directory: u8) -> PageKind {
    match directory {
        POSTING => PageKind::Postings,
        TERM => PageKind::Terms,
        DOCUMENT => PageKind::Documents,
        VISIBILITY | ERASES => PageKind::Visibility,
        PAGE_ROWS => PageKind::PrimaryLayout,
        _ => unreachable!("the tree accepts only known directory types"),
    }
}

fn synopsis_bits(key: &[u8]) -> impl Iterator<Item = usize> {
    let digest: [u8; 32] = Sha256::digest(key).into();
    (0..4).map(move |part| u16::from_le_bytes([digest[part * 2], digest[part * 2 + 1]]) as usize % (SYNOPSIS_BYTES * 8))
}

pub(super) fn term_key(column: u32, term: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(4 + term.len());
    key.extend_from_slice(&column.to_be_bytes());
    key.extend_from_slice(term.as_bytes());
    key
}

pub(super) fn ordinal(row: usize) -> [u8; 4] { (row as u32).to_be_bytes() }

pub(super) fn event_key(iid: &[u8], row: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(20);
    key.extend_from_slice(iid);
    key.extend_from_slice(&row.to_be_bytes());
    key
}

fn row_runs_for_page(array: &StructArray, start: usize, len: usize) -> Result<StructArray> {
    let column = array.column(0).as_list::<i64>();
    let offsets = column.value_offsets();
    let field_starts = &offsets[..column.len()];
    let Some(&last_field) = field_starts.last() else { return Ok(array.clone()); };
    let end = start.checked_add(len).ok_or_else(|| fault("Search row range exceeds its source"))?;
    if offsets.windows(2).any(|field| end > (field[1] - field[0]) as usize) {
        return Err(fault("Search row range exceeds its source"));
    }

    let values = column.values().as_primitive::<UInt32Type>();
    let count = len.checked_mul(column.len()).filter(|&count| count <= values.len())
        .ok_or_else(|| fault("Search row allocation exceeds its source"))?;
    let span = offsets[0] as usize + start..last_field as usize + end;
    let rows = if span.len() == count {
        if start == 0 && span.end == offsets[column.len()] as usize {
            return Ok(array.clone());
        }
        values.slice(span.start, count)
    } else {
        let mut rows = Vec::with_capacity(count);
        for &offset in field_starts {
            let offset = offset as usize;
            rows.extend_from_slice(&values.values()[offset + start..offset + end]);
        }
        UInt32Array::from(rows)
    };
    let item = item_of(&Table::RowRuns.fields()[0]);
    Table::RowRuns.array(vec![list(Arc::new(rows), std::iter::repeat_n(len, column.len()), item)?])
}

fn text_revision_rows(columns: &[FixedSizeBinaryArray], start: usize, len: usize) -> Result<StructArray> {
    let mut values = columns[0].slice(start, len);
    if columns.len() > 1 {
        let mut bytes = MutableBuffer::new(values.value_data().len() * columns.len());
        bytes.extend_from_slice(values.value_data());
        for column in &columns[1..] {
            bytes.extend_from_slice(column.slice(start, len).value_data());
        }
        values = FixedSizeBinaryArray::try_new(values.value_length(), bytes.into(), None).map_err(fault)?;
    }
    let item = item_of(&Table::TextRevisions.fields()[0]);
    Table::TextRevisions.array(vec![list(Arc::new(values), std::iter::repeat_n(len, columns.len()), item)?])
}

/// The tables a tree writes beside its terms and pages, each present where its format or build mode carries it.
pub(super) struct TreeExtras {
    pub(super) positions: Option<Vec<u32>>,
    pub(super) revisions: Option<Vec<FixedSizeBinaryArray>>,
    pub(super) token_sequences: Option<StructArray>,
    pub(super) erases: Option<StructArray>,
}

pub(super) fn write(writer: &mut Writer<impl Write>, mut fields: Vec<(Table, StructArray)>,
    [(_, events), (_, runs), (_, row_runs)]: [(Table, StructArray); 3], plan: PostingPlan,
    extras: TreeExtras, memory: &Arc<MemoryBudget>) -> Result<(TermSummaries, WrittenRoot)> {
    let TreeExtras { positions, revisions, token_sequences, erases } = extras;
    let take = |fields: &mut Vec<(Table, StructArray)>, field: Table| -> StructArray {
        let at = fields.iter().position(|(table, _)| *table as usize == field as usize).expect("writer populated this table");
        fields.remove(at).1
    };
    let terms = take(&mut fields, Table::Terms);
    let blocks = take(&mut fields, Table::Blocks);
    let impact_ids = take(&mut fields, Table::ImpactIds);
    let windows = take(&mut fields, Table::Windows);
    let pages = take(&mut fields, Table::Pages);
    let mut routing = BTreeMap::<u8, Vec<Child>>::new();
    let positions = positions.map(arrow_array::UInt32Array::from);
    let packed = positions.is_some();
    let mut directory = |writer: &mut _, kind, children: Vec<Child>| {
        if packed && children.len() <= 48 && children.iter().all(|child| child.lower.len() + child.upper.len() <= 256) {
            routing.insert(kind, children.clone());
        }
        write_directory(writer, children)
    };
    let members = fields.iter().find(|(shape, _)| matches!(shape, Table::Members)).expect("member starts are recorded");
    let member_starts = members.1.column(0).as_primitive::<UInt32Type>().clone();
    let page_starts = pages.column(0).as_primitive::<UInt32Type>();
    let frequencies = plan.write(writer)?;
    let postings = frequencies.into_iter().enumerate().map(|(index, page)| {
        let key = ordinal(index + super::paged::FIRST_POSTING_PAGE).to_vec();
        Child { lower: key.clone(), upper: key, page }
    }).collect();
    let posting_dir = directory(writer, POSTING, postings)?;

    let term_columns = terms.column(0).as_primitive::<UInt32Type>();
    let term_names = terms.column(1).as_string::<i32>();
    let mut synopsis = [0u8; SYNOPSIS_BYTES];
    for row in 0..terms.len() {
        for bit in synopsis_bits(&term_key(term_columns.value(row), term_names.value(row))) {
            synopsis[bit / 8] |= 1 << (bit % 8);
        }
    }
    let mut term_pages = Vec::new();
    let mut summaries = TermSummaries::default();
    let blocks = blocks.column(0).as_list::<i64>();
    let impact_ids = impact_ids.column(0).as_list::<i64>();
    for start in (0..terms.len()).step_by(TERM_ROWS) {
        let end = (start + TERM_ROWS).min(terms.len());
        let key = |row| term_key(term_columns.value(row), term_names.value(row));
        let nodes = (start..end).map(|row| rank_tree::write_term(writer, blocks, impact_ids, row)).collect::<Result<Vec<_>>>()?;
        let entry = [
            (Table::Terms, terms.slice(start, end - start)),
            (Table::RankNodes, rank_tree::nodes_array(&nodes)?),
            (Table::Blocks, rank_tree::inline_rows(blocks, &nodes, start, Table::Blocks, memory)?),
            (Table::ImpactIds, rank_tree::inline_rows(impact_ids, &nodes, start, Table::ImpactIds, memory)?),
        ];
        if token_sequences.is_some() {
            summaries.push(entry[0].1.clone(), entry[1].1.clone());
        }
        if packed && start == 0 && end == terms.len() && entry.iter().map(|(_, array)| array.get_array_memory_size()).sum::<usize>() <= 8192 {
            fields.extend(entry.iter().cloned());
        }
        let page = writer.page(entry)?;
        term_pages.push(Child { lower: key(start), upper: key(end - 1), page });
    }
    let term_dir = directory(writer, TERM, term_pages)?;

    let mut doc_pages = Vec::new();
    for start in (0..runs.len()).step_by(DOCUMENT_ROWS) {
        let end = (start + DOCUMENT_ROWS).min(runs.len());
        let first_window = window_of(start as u32) as usize;
        let last_window = window_of((end - 1) as u32) as usize;
        let start_row = Table::Pages.array(vec![Arc::new(arrow_array::UInt32Array::from(vec![start as u32]))])?;
        let mut fields = vec![(Table::Runs, runs.slice(start, end - start)), (Table::Pages, start_row),
            (Table::Windows, windows.slice(first_window, last_window - first_window + 1))];
        if let Some(sequences) = &token_sequences {
            let sequences = sequences.slice(start, end - start);
            let item = item_of(&Table::TokenSequences.fields()[2]);
            fields.push((Table::TokenSequences, Table::TokenSequences.array(vec![
                sequences.column(0).clone(), sequences.column(1).clone(),
                list(Arc::new(arrow_array::StringArray::from(Vec::<&str>::new())), std::iter::repeat_n(0, end - start), item)?,
                sequences.column(3).clone(), sequences.column(4).clone(), sequences.column(5).clone(),
            ])?));
        }
        let page = writer.page(fields)?;
        doc_pages.push(Child { lower: ordinal(start).to_vec(), upper: ordinal(end - 1).to_vec(), page });
    }
    let doc_dir = directory(writer, DOCUMENT, doc_pages)?;

    let iids = events.column(0).as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().expect("search IID layout");
    let mut event_pages = Vec::new();
    if let Some(sequences) = &token_sequences {
        for start in (0..sequences.len()).step_by(DOCUMENT_ROWS) {
            let end = (start + DOCUMENT_ROWS).min(sequences.len());
            let page = writer.page([(Table::TokenSequences, sequences.slice(start, end - start))])?;
            event_pages.push(Child { lower: ordinal(start).to_vec(), upper: ordinal(end - 1).to_vec(), page });
        }
    }
    for start in (0..events.len()).step_by(EVENT_ROWS) {
        let end = (start + EVENT_ROWS).min(events.len());
        let start_row = Table::Pages.array(vec![Arc::new(arrow_array::UInt32Array::from(vec![start as u32]))])?;
        let mut fields = vec![(Table::Events, events.slice(start, end - start)), (Table::Pages, start_row),
            (Table::RowRuns, row_runs_for_page(&row_runs, start, end - start)?)];
        if let Some(positions) = &positions {
            let (mut members, mut pages, mut local_rows) = (Vec::new(), Vec::new(), Vec::new());
            for row in start as u32..end as u32 {
                let page = page_starts.values().partition_point(|&first| first <= row).checked_sub(1)
                    .ok_or_else(|| fault("Search event precedes its primary page"))?;
                let member = member_starts.values().partition_point(|&first| first <= page as u32).checked_sub(1)
                    .ok_or_else(|| fault("Search page precedes its primary member"))?;
                members.push(member as u32);
                pages.push(page as u32 - member_starts.value(member));
                local_rows.push(row - page_starts.value(page));
            }
            fields.push((Table::Versions, Table::Versions.array(vec![
                Arc::new(positions.slice(start, end - start)),
                Arc::new(arrow_array::UInt32Array::from(members)), Arc::new(arrow_array::UInt32Array::from(pages)),
                Arc::new(arrow_array::UInt32Array::from(local_rows)),
            ])?));
        }
        if let Some(revisions) = &revisions {
            fields.push((Table::TextRevisions, text_revision_rows(revisions, start, end - start)?));
        }
        let page = writer.page(fields)?;
        event_pages.push(Child {
            lower: event_key(iids.value(start), start as u32), upper: event_key(iids.value(end - 1), (end - 1) as u32), page,
        });
    }
    let event_dir = directory(writer, VISIBILITY, event_pages)?;
    let counts = Table::Pages.array(vec![Arc::new(arrow_array::UInt32Array::from(vec![events.len() as u32, runs.len() as u32]))])?;
    let page_map = writer.page([(Table::Pages, pages)])?;
    let page_dir = directory(writer, PAGE_ROWS, vec![Child { lower: ordinal(0).to_vec(), upper: ordinal(0).to_vec(), page: page_map }])?;
    fields.push((Table::Pages, counts));
    fields.push((Table::Synopsis, Table::Synopsis.array(vec![Arc::new(
        arrow_array::FixedSizeBinaryArray::try_from_iter([synopsis].iter()).map_err(fault)?,
    )])?));
    let mut directories = vec![(POSTING, posting_dir), (TERM, term_dir), (DOCUMENT, doc_dir), (VISIBILITY, event_dir), (PAGE_ROWS, page_dir)];
    if token_sequences.is_some() || revisions.is_some() {
        let mut erase_pages = Vec::new();
        if let Some(erases) = erases {
            for start in (0..erases.len()).step_by(EVENT_ROWS) {
                let end = (start + EVENT_ROWS).min(erases.len());
                let page = writer.page([(Table::Erases, erases.slice(start, end - start))])?;
                erase_pages.push(Child { lower: ordinal(start).to_vec(), upper: ordinal(end - 1).to_vec(), page });
            }
        }
        directories.push((ERASES, directory(writer, ERASES, erase_pages)?));
    }
    fields.push((Table::Root, root_table(&directories)?));
    if packed {
        let mut direct = Vec::new();
        let mut bytes = 0;
        for kind in [TERM, VISIBILITY, DOCUMENT, PAGE_ROWS, POSTING] {
            let Some(children) = routing.remove(&kind) else { continue; };
            let added: usize = children.iter().map(|child| child.lower.len() + child.upper.len() + 64).sum();
            if direct.len() + children.len() <= 48 && bytes + added <= 4096 {
                bytes += added;
                direct.extend(children.into_iter().map(|child| (kind, child)));
            }
        }
        fields.push((Table::Routes, inline_routes(&direct)?));
    }
    let root = writer.root_page(fields)?;
    let range = root.range()?;
    if range.end - range.start > MAX_ROOT_BYTES { return Err(fault("Search root exceeds its read budget")); }
    Ok((summaries, WrittenRoot { root }))
}

pub(super) struct WrittenRoot {
    root: RootSpan,
}

impl WrittenRoot {
    pub(super) fn finish(self, length: u64, format: i32) -> WrittenTree {
        WrittenTree { root: self.root, length, format }
    }
}

pub(crate) struct WrittenTree {
    root: RootSpan,
    length: u64,
    format: i32,
}

impl WrittenTree {
    pub(crate) fn encode(self) -> EncodedTreeLocator {
        let locator = TreeLocator { length: self.length, root: self.root, format: self.format };
        EncodedTreeLocator { length: self.length, text: locator.encode() }
    }
}

/// Where a search tree's root lies in its object: positions alone, which no term the tree holds derives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TreeLocator {
    pub length: u64,
    root: RootSpan,
    format: i32,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct TreeLocation {
    length: u64,
    root: RootSpan,
    format: i32,
}

pub(crate) struct EncodedTreeLocator {
    pub length: u64,
    pub text: String,
}

#[cfg(test)]
impl EncodedTreeLocator {
    pub fn read(input: &mut File, format: i32) -> Result<Self> {
        let length = input.metadata().map_err(fault)?.len();
        let locator = FooterLocator::read(input, length)?;
        let footer_len = locator.length - locator.start - 10;
        input.seek(SeekFrom::Start(locator.start as u64)).map_err(fault)?;
        let mut footer = vec![0; footer_len];
        input.read_exact(&mut footer).map_err(fault)?;
        let footer = arrow_ipc::root_as_footer(&footer).map_err(fault)?;
        let batches = footer.recordBatches().filter(|batches| !batches.is_empty())
            .ok_or_else(|| corrupt("Search tree has no root batch"))?;
        let block = batches.get(batches.len() - 1);
        let root = RootSpan { offset: u64::try_from(block.offset()).map_err(fault)?,
            metadata: u32::try_from(block.metaDataLength()).map_err(fault)?, body: u64::try_from(block.bodyLength()).map_err(fault)? };
        let range = root.range()?;
        if range.end > locator.start as u64 || range.end - range.start > MAX_ROOT_BYTES {
            return Err(corrupt("Search root range is invalid"));
        }
        Ok(WrittenRoot { root }.finish(locator.length as u64, format).encode())
    }
}

impl TreeLocator {
    pub fn encode(&self) -> String {
        let prefix = match self.format { LOGICAL_FORMAT_VERSION => "v16:", PACKED_FORMAT_VERSION => "v15:", _ => "" };
        format!("{prefix}{}:{}:{}:{}", self.length, self.root.offset, self.root.metadata, self.root.body)
    }

    /// The locator `value` encodes; `None` for one that carries more than the root's position.
    pub fn decode(value: &str) -> Option<Self> {
        let (format, value) = if let Some(value) = value.strip_prefix("v16:") { (LOGICAL_FORMAT_VERSION, value) }
            else if let Some(value) = value.strip_prefix("v15:") { (PACKED_FORMAT_VERSION, value) }
            else { (TREE_FORMAT_VERSION, value) };
        let mut fields = value.split(':');
        let length = fields.next()?.parse().ok()?;
        let offset = fields.next()?.parse().ok()?;
        let metadata = fields.next()?.parse().ok()?;
        let body = fields.next()?.parse().ok()?;
        if fields.next().is_some() { return None; }
        let root = RootSpan { offset, metadata, body };
        let range = root.range().ok()?;
        if range.end > length || range.end - range.start > MAX_ROOT_BYTES { return None; }
        Some(Self { length, root, format })
    }

    pub fn location(&self) -> TreeLocation { TreeLocation { length: self.length, root: self.root, format: self.format } }
    pub fn format(&self) -> i32 { self.format }
}

/// Whether `value` carries more than a root's position: a digest of the root's plaintext, a synopsis of the tree's
/// terms or an inline copy of its root, each of which confirms a guessed term without the tree's unit key.
pub(crate) fn locator_reveals_terms(value: &str) -> bool {
    let value = value.strip_prefix("v16:").or_else(|| value.strip_prefix("v15:")).unwrap_or(value);
    value.split(':').count() > 4
}

pub(crate) struct TreeFile {
    reader: TreeReader,
    root: RecordBatch,
    directories: BTreeMap<u8, DirectoryRef>,
    routes: BTreeMap<u8, Vec<DecodedChild>>,
    format: i32,
}

pub(crate) struct PackedEvent {
    pub header: EventHeader,
    pub member: u32,
    pub page: u32,
    pub row: u32,
    pub document: Option<u32>,
    pub revision: Option<TextRevision>,
}

pub(crate) struct LogicalDocument {
    pub iid: Iid,
    pub sql_id: Option<i64>,
    pub field: usize,
    pub revision: TextRevision,
    pub tokens: arrow_array::StringArray,
    pub position: super::SearchPosition,
}

impl TreeFile {
    pub async fn remote(storage: Arc<BufferPool>, object: ObjectKey, cache: Arc<PageCache>, spec: super::TreeFileSpec<'_>,
        memory: Arc<MemoryBudget>) -> Result<Self> {
        let super::TreeFileSpec { locator, columns, identity, version } = spec;
        Self::open(PageSource::Remote(PageOwner::new(&storage, object, cache)), locator, Some(columns), identity, version, memory).await
    }

    pub async fn local(bytes: Buffer, cache: Option<(Arc<BufferPool>, ObjectKey, Arc<PageCache>)>, locator: &TreeLocator,
        columns: &[String], identity: &str, version: i64, memory: Arc<MemoryBudget>) -> Result<Self> {
        if bytes.len() as u64 != locator.length { return Err(corrupt("Search root size disagrees with the object")); }
        let owner = cache.map(|(storage, object, cache)| PageOwner::new(&storage, object, cache));
        Self::open(PageSource::Local { bytes, owner }, locator, Some(columns), identity, version, memory).await
    }

    /// A tree held in memory, opened under the columns its root records rather than its definition's: for a reader
    /// that holds only the run's record, which names its identity and version but not its columns.
    pub(crate) async fn under_recorded_columns(bytes: Buffer, locator: &TreeLocator, identity: &str, version: i64, memory: Arc<MemoryBudget>) -> Result<Self> {
        if bytes.len() as u64 != locator.length { return Err(corrupt("Search root size disagrees with the object")); }
        Self::open(PageSource::Local { bytes, owner: None }, locator, None, identity, version, memory).await
    }

    async fn open(source: PageSource, locator: &TreeLocator, columns: Option<&[String]>, identity: &str, version: i64,
        memory: Arc<MemoryBudget>) -> Result<Self> {
        let reader = TreeReader::new(source, locator.length, locator.format, memory);
        let root = reader.root(locator.root).await?;
        Self::check_root_identity(&root, locator.format, columns, identity, version)?;
        let directories = read_root(&root)?;
        if !directories.keys().copied().eq([POSTING, TERM, DOCUMENT, VISIBILITY, PAGE_ROWS].into_iter()
            .chain((locator.format == LOGICAL_FORMAT_VERSION).then_some(ERASES)))
            || directories.values().any(|dir| dir.page.offset >= locator.root.offset) {
            return Err(corrupt("Search tree root has incomplete directories"));
        }
        let routes = if locator.format >= PACKED_FORMAT_VERSION { read_inline_routes(&root, &directories)? } else { BTreeMap::new() };
        Ok(Self { reader, root, directories, routes, format: locator.format })
    }

    /// `columns` is `None` for a reader that takes the columns the root records.
    fn check_root_identity(root: &RecordBatch, format: i32, columns: Option<&[String]>, identity: &str, version: i64) -> Result<()> {
        let header = table(root, Table::Header);
        let definitions = header.column(2).as_primitive::<Int64Type>();
        let names = table(root, Table::Columns);
        let keys = header.column(3).as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().expect("search identity layout");
        if header.len() != 1 || definitions.is_null(0) || definitions.value(0) != version
            || header.column(0).as_primitive::<Int32Type>().value(0) != format
            || header.column(1).as_primitive::<Int32Type>().value(0) != rtdb_text::ANALYZER_VERSION
            || keys.value(0) != artefact_digest(identity)
            || columns.is_some_and(|columns| !names.column(0).as_string::<i32>().iter().eq(columns.iter().map(|column| Some(column.as_str())))) {
            return Err(corrupt("Search tree belongs to another index"));
        }
        Ok(())
    }

    pub fn check_identity(&self, columns: &[String], identity: &str, version: i64) -> Result<()> {
        Self::check_root_identity(&self.root, self.format, Some(columns), identity, version)
    }

    pub(super) fn root(&self) -> &RecordBatch { &self.root }
    pub(crate) fn format(&self) -> i32 { self.format }

    pub(super) fn reader(&self) -> &TreeReader { &self.reader }

    pub fn sections(&self) -> Result<Vec<super::Section>> { super::sections_of(&table(&self.root, Table::Sections)) }

    pub async fn verify(&self) -> Result<()> {
        for &kind in self.directories.keys() {
            let pages = self.reader.leaves(self.directories[&kind]).await?;
            if self.routes.get(&kind).is_some_and(|route| !route.iter().map(|child| child.page).eq(pages.iter().copied())) {
                return Err(corrupt("Inline search route does not cover its directory"));
            }
            for page in pages { self.reader.page(page, page_kind(kind)).await?; }
        }
        rank_tree::materialize_blocks(&self.reader, &self.all(TERM).await?).await?;
        Ok(())
    }

    pub(crate) async fn exact(&self, columns: &[String], column: usize, queries: &[&rtdb_text::Query], all_runs: bool,
        memory: &Arc<MemoryBudget>) -> Result<super::SearchFile> {
        use super::manifest::{Manifest, validate_term_blocks, window_count};

        if !matches!(self.format, TREE_FORMAT_VERSION | PACKED_FORMAT_VERSION) {
            return Err(corrupt("Exact trie search requires a combined search tree"));
        }
        let counts = table(&self.root, Table::Pages);
        if counts.len() != 2 || counts.column(0).null_count() != 0 {
            return Err(corrupt("Search tree has no row and document counts"));
        }
        let documents = counts.column(0).as_primitive::<UInt32Type>().value(1);
        if documents >= super::NULL_DOC { return Err(corrupt("Search tree has too many documents")); }

        let query_bytes = queries.iter().flat_map(|query| query.terms()).fold(4096usize, |bytes, term| {
            bytes.saturating_add(512).saturating_add(term.len().saturating_mul(3))
        });
        let mut plan = memory.reserve(query_bytes)?;
        let mut retained = memory.reserve(columns.iter().fold(4096usize, |bytes, name| bytes.saturating_add(128 + name.len()))
            .saturating_add(table(&self.root, Table::Members).len().saturating_mul(32))
            .saturating_add(table(&self.root, Table::Sections).len().saturating_mul(2 * size_of::<super::Section>())))?;
        let terms = queries.iter().flat_map(|query| query.terms()).cloned().collect::<BTreeSet<_>>()
            .into_iter().collect::<Vec<_>>();
        let term_pages = self.term_pages(column as u32, &terms).await?;
        let mut selected = Vec::new();
        let mut posting_ordinals = BTreeSet::new();
        let mut document_ordinals = BTreeSet::new();
        let mut slots = BTreeSet::new();
        for (name, page) in terms.into_iter().zip(term_pages) {
            let Some(page) = page else { continue; };
            let Some(term) = self.exact_term(&page, column as u32, name, documents, &mut retained).await? else { continue; };
            let block_bytes = term.blocks.iter().fold(0usize, |bytes, block| {
                bytes
                    .saturating_add(size_of::<super::paged::Block>())
                    .saturating_add(block.impacts.len().saturating_mul(size_of::<super::postings::Impact>()))
            });
            grow_exact(&mut plan, block_bytes)?;
            validate_term_blocks(&term.blocks, term.frequency, window_count(documents), &mut slots)?;
            let positions = queries.iter().any(|query| super::needs_positions(query, &term.name));
            for block in &term.blocks {
                plan_ordinal(&mut posting_ordinals, block.page, &mut plan)?;
                if positions { plan_ordinal(&mut posting_ordinals, block.page + 1, &mut plan)?; }
                if !all_runs {
                    for impact in &block.impacts {
                        let page = (document_range(impact.window).0 as usize / DOCUMENT_ROWS) * DOCUMENT_ROWS;
                        plan_ordinal(&mut document_ordinals, page, &mut plan)?;
                    }
                }
            }
            selected.push(term);
        }
        if all_runs {
            for page in (0..documents as usize).step_by(DOCUMENT_ROWS) {
                plan_ordinal(&mut document_ordinals, page, &mut plan)?;
            }
        }
        grow_exact(&mut retained, posting_ordinals.len().saturating_add(document_ordinals.len()).saturating_mul(256))?;
        let postings = self.find_ordinals(POSTING, posting_ordinals.clone()).await?;
        let runs = self.find_ordinals(DOCUMENT, document_ordinals.clone()).await?;
        if !postings.keys().copied().eq(posting_ordinals) || !runs.keys().copied().eq(document_ordinals) {
            return Err(corrupt("Search tree omits a requested posting or document page"));
        }

        // Other tries use these events to cut visibility, even when this tree has no queried term.
        let mut references = Vec::new();
        let walk = memory.reserve(page_tree::DIRECTORY_WALK_BYTES)?;
        self.reader.visit_leaves(self.directories[&VISIBILITY], None, |page| {
            grow_exact(&mut plan, 512)?;
            references.push(page);
            Ok(())
        }).await?;
        drop(walk);
        grow_exact(&mut retained, references.len().saturating_mul(256))?;
        let mut pages = self.reader.pages(references.clone(), PageKind::Visibility).await?;
        let events = references.into_iter()
            .map(|reference| pages.remove(&reference).ok_or_else(|| corrupt("Search page was omitted")))
            .collect::<Result<Vec<_>>>()?;
        let primary = self.find(PAGE_ROWS, &ordinal(0)).await?.ok_or_else(|| corrupt("Search tree has no primary page starts"))?;
        let manifest = Manifest::read_tree(&self.root, &primary, documents, column, selected, events, runs)?;
        let reader = super::layout::Reader::from_sparse_checked_batches(postings, self.format);
        Ok(super::SearchFile::with_manifest(reader, columns, manifest).with_reservation(retained))
    }

    async fn exact_term(&self, page: &RecordBatch, column: u32, name: String, documents: u32,
        retained: &mut Arc<MemoryReservation>,
    ) -> Result<Option<super::manifest::ScopedTerm>> {
        use futures::TryStreamExt;

        let terms = table(page, Table::Terms);
        let columns = terms.column(0).as_primitive::<UInt32Type>();
        let names = terms.column(1).as_string::<i32>();
        let frequencies = terms.column(4).as_primitive::<UInt32Type>();
        let mut entries = (0..terms.len()).filter(|&row| columns.value(row) == column && names.value(row) == name.as_str());
        let Some(row) = entries.next() else { return Ok(None); };
        let frequency = frequencies.value(row);
        if entries.next().is_some() || !(1..=documents).contains(&frequency) {
            return Err(corrupt("Search tree term directory is invalid"));
        }
        grow_exact(retained, 256usize.saturating_add(name.capacity()))?;
        let node = rank_tree::node_at(&table(page, Table::RankNodes), row)?;
        let mut blocks = Vec::new();
        if node.page.is_some() {
            let _walk = retained.budget().reserve(rank_tree::TRAVERSAL_BYTES)?;
            let leaves = rank_tree::leaf_stream(&self.reader, node, node.first, node.last);
            futures::pin_mut!(leaves);
            while let Some(leaf) = leaves.try_next().await? {
                let (table, _) = rank_tree::leaf_arrays(&self.reader, leaf).await?;
                let entries = table.column(0).as_list::<i64>();
                if entries.len() != 1 || entries.is_null(0) { return Err(corrupt("Search term has an invalid rank leaf")); }
                append_exact_blocks(&mut blocks, entries, 0, retained)?;
            }
        } else {
            let table = table(page, Table::Blocks);
            let entries = table.column(0).as_list::<i64>();
            if row >= entries.len() || entries.is_null(row) { return Err(corrupt("Search term has no inline blocks")); }
            append_exact_blocks(&mut blocks, entries, row, retained)?;
        }
        Ok(Some(super::manifest::ScopedTerm { name, frequency, blocks }))
    }

    #[cfg(test)]
    pub(super) async fn page_reference_for_test(&self, kind: u8, key: &[u8]) -> Result<Option<PageRef>> {
        self.reader.find(self.directories[&kind], key).await
    }

    pub(super) async fn find(&self, kind: u8, key: &[u8]) -> Result<Option<RecordBatch>> {
        if let Some(page) = self.reference(kind, key).await? {
            return self.reader.page(page, page_kind(kind)).await.map(Some);
        }
        Ok(None)
    }

    async fn reference(&self, kind: u8, key: &[u8]) -> Result<Option<PageRef>> {
        match self.routes.get(&kind) {
            Some(children) => Ok(direct_reference(children, key)),
            None => self.reader.find(self.directories[&kind], key).await,
        }
    }

    pub(super) async fn term_pages(&self, column: u32, names: &[String]) -> Result<Vec<Option<RecordBatch>>> {
        if self.format >= PACKED_FORMAT_VERSION && !table(&self.root, Table::Terms).is_empty() {
            return Ok(names.iter().map(|_| Some(self.root.clone())).collect());
        }
        let requests = if let Some(children) = self.routes.get(&TERM) {
            names.iter().map(|name| direct_reference(children, &term_key(column, name))).collect::<Vec<_>>()
        } else {
            let mut positions: Vec<_> = names.iter().enumerate().map(|(i, name)| (term_key(column, name), i)).collect();
            positions.sort_unstable();
            let keys: Vec<_> = positions.iter().map(|(key, _)| key.as_slice()).collect();
            let pages = self.reader.find_sorted_keys(self.directories[&TERM], &keys).await?;
            let mut requests = vec![None; names.len()];
            for ((_, position), page) in positions.into_iter().zip(pages) { requests[position] = page; }
            requests
        };
        let unique = requests.iter().flatten().copied().collect::<BTreeSet<_>>().into_iter().collect();
        let pages = self.reader.pages(unique, PageKind::Terms).await?;
        Ok(requests.into_iter().map(|request| request.map(|page| pages[&page].clone())).collect())
    }

    pub(super) async fn all(&self, kind: u8) -> Result<Vec<RecordBatch>> {
        let references = self.reader.leaves(self.directories[&kind]).await?;
        let mut pages = self.reader.pages(references.clone(), page_kind(kind)).await?;
        references.into_iter().map(|reference| pages.remove(&reference).ok_or_else(|| corrupt("Search page was omitted"))).collect()
    }

    pub(crate) async fn visit_term_summaries(&self, mut visit: impl FnMut(u32, &str, crate::term_directory::TermStats) -> Result<()> + Send) -> Result<()> {
        for reference in self.reader.leaves(self.directories[&TERM]).await? {
            let page = self.reader.page(reference, PageKind::Terms).await?;
            let terms = table(&page, Table::Terms);
            let nodes = table(&page, Table::RankNodes);
            TermSummaries::visit_page(&terms, &nodes, &mut visit)?;
        }
        Ok(())
    }

    pub(super) async fn find_ordinals(&self, kind: u8, ordinals: std::collections::BTreeSet<usize>) -> Result<BTreeMap<usize, RecordBatch>> {
        let references = match self.routes.get(&kind) {
            Some(children) => ordinals.into_iter().filter_map(|row| direct_reference(children, &ordinal(row)).map(|page| (row, page))).collect(),
            None => self.reader.find_ordinals(self.directories[&kind], ordinals.into_iter().collect()).await?,
        };
        let pages = self.reader.pages(references.iter().map(|(_, reference)| *reference).collect(), page_kind(kind)).await?;
        references.into_iter().map(|(ordinal, reference)| {
            pages.get(&reference).cloned().map(|page| (ordinal, page)).ok_or_else(|| corrupt("Search page was omitted"))
        }).collect()
    }

    pub(crate) async fn events(&self, iid: [u8; 16]) -> Result<Vec<super::KeyedEvent>> {
        let low = event_key(&iid, 0);
        let high = event_key(&iid, u32::MAX);
        let mut found = Vec::new();
        for page in self.reader.between(self.directories[&VISIBILITY], Some((&low, &high))).await? {
            let batch = self.reader.page(page, PageKind::Visibility).await?;
            let events = table(&batch, Table::Events);
            let keys = events.column(0).as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().expect("search IID layout");
            let bounds: [_; 3] = std::array::from_fn(|column| events.column(column + 1).as_primitive::<Int64Type>());
            let operations = events.column(4).as_primitive::<arrow_array::types::UInt8Type>();
            let start = lower_bound(keys.len(), |row| keys.value(row) < iid.as_slice());
            let end = lower_bound(keys.len(), |row| keys.value(row) <= iid.as_slice());
            for row in start..end {
                found.push(super::KeyedEvent { position: super::read_event_position(events.column(6).as_ref(), row), system_from: bounds[0].value(row), valid_from: bounds[1].value(row),
                    valid_to: bounds[2].value(row), op: super::op_of(operations.value(row))? });
            }
        }
        Ok(found)
    }

    pub(crate) async fn versions(&self, iids: &BTreeSet<Iid>, column: usize, budget: &Arc<MemoryBudget>)
        -> Result<(BTreeMap<Iid, Vec<PackedEvent>>, Arc<MemoryReservation>)> {
        if self.format < PACKED_FORMAT_VERSION { return Err(corrupt("Search pack does not record logical versions")); }
        let mut reservation = budget.reserve(4096usize.saturating_add(iids.len().saturating_mul(192)))?;
        let ranges: Vec<_> = iids.iter().map(|iid| (event_key(&iid.0, 0), event_key(&iid.0, u32::MAX))).collect();
        let pages = match self.routes.get(&VISIBILITY) {
            Some(children) => children.iter().filter(|child| {
                let index = ranges.partition_point(|(_, upper)| upper.as_slice() < child.lower.as_slice());
                ranges.get(index).is_some_and(|(lower, _)| lower.as_slice() <= child.upper.as_slice())
            }).map(|child| child.page).collect(),
            None => self.reader.covering(self.directories[&VISIBILITY], &ranges).await?,
        };
        let batches = self.reader.pages(pages, PageKind::Visibility).await?;
        let mut found = BTreeMap::<Iid, Vec<PackedEvent>>::new();
        let mut count = 0usize;
        for batch in batches.values() {
            let events = table(batch, Table::Events);
            let versions = table(batch, Table::Versions);
            let keys = events.column(0).as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().expect("search IID layout");
            let bounds: [_; 3] = std::array::from_fn(|index| events.column(index + 1).as_primitive::<Int64Type>());
            let operations = events.column(4).as_primitive::<arrow_array::types::UInt8Type>();
            let locations: [_; 4] = std::array::from_fn(|index| versions.column(index).as_primitive::<UInt32Type>());
            let row_runs = table(batch, Table::RowRuns);
            let columns = row_runs.column(0).as_list::<i64>();
            if events.is_empty() || versions.len() != events.len() || column >= columns.len() || versions.columns().iter().any(|values| values.null_count() != 0) {
                return Err(corrupt("Search visibility page has incomplete version references"));
            }
            let docs = columns.value(column);
            let docs = docs.as_primitive::<UInt32Type>();
            if docs.len() != events.len() || docs.null_count() != 0 {
                return Err(corrupt("Search version references have an incomplete row map"));
            }
            let proofs = if self.format == LOGICAL_FORMAT_VERSION {
                let proofs = table(batch, Table::TextRevisions);
                let fields = proofs.column(0).as_list::<i64>();
                if column >= fields.len() { return Err(corrupt("History pack omits its text revisions")); }
                let digests = fields.value(column);
                if digests.len() != events.len() || digests.null_count() != 0 { return Err(corrupt("History text revisions have the wrong size")); }
                Some(digests)
            } else { None };
            let first = Iid::from_slice(keys.value(0))?;
            let last = Iid::from_slice(keys.value(keys.len() - 1))?;
            if first > last { return Err(corrupt("Search versions have an invalid IID range")); }
            for &iid in iids.range(first..=last) {
                let start = lower_bound(keys.len(), |row| keys.value(row) < iid.0.as_slice());
                let end = lower_bound(keys.len(), |row| keys.value(row) <= iid.0.as_slice());
                count = count.saturating_add(end - start);
                Arc::get_mut(&mut reservation).expect("version reads own their scratch")
                    .grow_to(4096usize.saturating_add(iids.len().saturating_mul(192)).saturating_add(count.saturating_mul(192)))?;
                for row in start..end {
                    let document = docs.value(row);
                    found.entry(iid).or_default().push(PackedEvent {
                        header: EventHeader { position: super::read_event_position(events.column(6).as_ref(), row), iid, system_from: Timestamp(bounds[0].value(row)), commit_position: locations[0].value(row),
                            valid_time: Interval::from_micros(bounds[1].value(row), bounds[2].value(row))?, op: super::op_of(operations.value(row))? },
                        member: locations[1].value(row), page: locations[2].value(row), row: locations[3].value(row),
                        document: (document < super::NULL_DOC).then_some(document),
                        revision: proofs.as_ref().and_then(|proofs| {
                            let array = proofs.as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().expect("history revision layout");
                            let value = array.value(row);
                            (value[0] == 1).then(|| value[1..].try_into().expect("history revisions are 32 bytes"))
                        }),
                    });
                }
            }
        }
        Ok((found, reservation))
    }

    pub(crate) async fn documents(&self) -> Result<Vec<LogicalDocument>> {
        let mut documents = Vec::new();
        self.visit_document_pages(|page| {
            for document in page { documents.push(document?); }
            Ok(())
        }).await?;
        Ok(documents)
    }

    pub(crate) async fn visit_document_pages(
        &self, mut visit: impl FnMut(&mut dyn ExactSizeIterator<Item = Result<LogicalDocument>>) -> Result<()> + Send,
    ) -> Result<()> {
        use rtdb_columnar::EntityIdRef;
        if self.format != LOGICAL_FORMAT_VERSION { return Err(corrupt("Expected a logical search run")); }
        let records = self.reader.leaves(self.directories[&DOCUMENT]).await?;
        let payload = self.reader.leaves(self.directories[&VISIBILITY]).await?;
        if records.len() != payload.len() { return Err(corrupt("Search run omits analyzed token pages")); }
        for (record, payload) in records.into_iter().zip(payload) {
            let batch = self.reader.page(record, page_kind(DOCUMENT)).await?;
            let payload = self.reader.page(payload, page_kind(VISIBILITY)).await?;
            let runs = table(&batch, Table::Runs);
            let sequences = table(&payload, Table::TokenSequences);
            if sequences.len() != runs.len() { return Err(corrupt("Search run is missing token sequences")); }
            let iids = runs.column(0).as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().expect("search IID layout");
            let ids = runs.column(2).as_binary::<i32>();
            let fields = sequences.column(0).as_primitive::<UInt32Type>();
            let revisions = sequences.column(1).as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().expect("search revision layout");
            let tokens = sequences.column(2).as_list::<i64>();
            let mut documents = (0..sequences.len()).map(|row| {
                let sql_id = if ids.is_valid(row) {
                    match EntityIdRef::from_handle_bytes(ids.value(row))? { EntityIdRef::Integer(id) => Some(id), _ => None }
                } else { None };
                Ok(LogicalDocument { iid: Iid::from_slice(iids.value(row))?, sql_id,
                    field: fields.value(row) as usize, revision: revisions.value(row).try_into().map_err(fault)?,
                    tokens: tokens.value(row).as_string::<i32>().clone(),
                    position: (Timestamp(sequences.column(3).as_primitive::<Int64Type>().value(row)),
                        super::read_event_position(sequences.column(5).as_ref(), row),
                        sequences.column(4).as_primitive::<UInt32Type>().value(row)) })
            });
            visit(&mut documents)?;
        }
        Ok(())
    }

    pub(crate) async fn erases(&self, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<(BTreeMap<Iid, super::SearchPosition>, Credit)> {
        const ERASE_ENTRY_BYTES: usize = size_of::<(Iid, super::SearchPosition)>() + 64;
        let mut erases = BTreeMap::new();
        let credit = Credit::new(memory);
        for batch in self.all(ERASES).await? {
            let rows = table(&batch, Table::Erases);
            credit.charge(rows.len().saturating_mul(ERASE_ENTRY_BYTES))?;
            let iids = rows.column(0).as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>().expect("erase IID layout");
            let times = rows.column(1).as_primitive::<Int64Type>();
            let positions = rows.column(2).as_primitive::<UInt32Type>();
            for row in 0..rows.len() {
                if erases.insert(Iid::from_slice(iids.value(row))?, (Timestamp(times.value(row)), super::read_event_position(rows.column(3).as_ref(), row), positions.value(row))).is_some() {
                    return Err(corrupt("Search file repeats an erase witness"));
                }
            }
        }
        Ok((erases, credit))
    }
}

fn grow_exact(reservation: &mut Arc<MemoryReservation>, bytes: usize) -> Result<()> {
    let reservation = Arc::get_mut(reservation).expect("the unfinished exact view owns its reservation");
    reservation.grow_to(reservation.bytes().saturating_add(bytes))
}

fn plan_ordinal(ordinals: &mut BTreeSet<usize>, ordinal: usize, plan: &mut Arc<MemoryReservation>) -> Result<()> {
    if !ordinals.contains(&ordinal) {
        grow_exact(plan, 512)?;
        ordinals.insert(ordinal);
    }
    Ok(())
}

fn append_exact_blocks(blocks: &mut Vec<super::paged::Block>, entries: &arrow_array::LargeListArray, row: usize,
    retained: &mut Arc<MemoryReservation>,
) -> Result<()> {
    let rows = entries.value(row);
    let impacts = rows.as_struct().column(3).as_list::<i64>().value_offsets();
    let impact_count = (impacts[impacts.len() - 1] - impacts[0]) as usize;
    grow_exact(retained, rows.len().saturating_mul(2 * size_of::<super::paged::Block>())
        .saturating_add(impact_count.saturating_mul(size_of::<super::postings::Impact>())))?;
    let _staging = retained.budget().reserve(rows.len().saturating_mul(size_of::<super::paged::Block>()))?;
    blocks.extend(super::paged::blocks(entries, row));
    Ok(())
}

fn direct_reference(children: &[DecodedChild], key: &[u8]) -> Option<PageRef> {
    let index = children.partition_point(|child| child.upper.as_slice() < key);
    children.get(index).filter(|child| child.lower.as_slice() <= key).map(|child| child.page)
}

fn lower_bound(len: usize, before: impl Fn(usize) -> bool) -> usize {
    let mut from = 0;
    let mut to = len;
    while from < to {
        let middle = from + (to - from) / 2;
        if before(middle) { from = middle + 1; } else { to = middle; }
    }
    from
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use super::*;
    use super::super::FileSpec;
    use rtdb_format::log::proto::SearchRun;
    use rtdb_columnar::object_keys::TableSlug;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::{ObjectStore};
    use rtdb_text::{Query, Scorer};
    fn tokens(text: &str) -> Vec<String> { rtdb_text::Analyzer::Simple.tokens(text) }
    use rtdb_value::{id::EntityId, time::{EventOp, Interval, TemporalBounds}, timestamp::Timestamp};

    /// Postings builds carry a text revision per document, which a plain SearchRow page does not.
    struct Revised(Vec<super::super::SearchRow>);

    impl super::super::SearchPage for Revised {
        fn len(&self) -> usize { self.0.len() }

        fn row(&mut self, row: usize, columns: &[String]) -> Result<super::super::IndexedRow<'_>> {
            let mut indexed = super::super::SearchPage::row(&mut self.0, row, columns)?;
            indexed.revisions = vec![Some([row as u8; 32]); columns.len()];
            Ok(indexed)
        }
    }

    fn logical_run(columns: &[String]) -> Result<(TableSlug, SearchRun, Vec<u8>, std::ops::Range<usize>)> {
        use super::super::{BuildMode, SearchRow, write_group_as};

        let slug = TableSlug::recorded("docs")?;
        let mut run = SearchRun {
            definition_ordinal: Some(16_390), encoding: Some("docs-f16".into()), definition_version: Some(1), blocks: vec![0],
            source_rows: Some(1), ..Default::default()
        };
        let identity = crate::lane::run_identity(&slug, &run.artefact_id(), run.definition_version(), &run.blocks, run.rebuild(), run.allocation());
        let rows = vec![SearchRow {
            position: None, identity: None, iid: [1; 16], system_from: 1, valid_from: 0, valid_to: i64::MAX,
            op: EventOp::Put, values: vec![Some(tokens("invoice"))],
        }];
        let mut bytes = Vec::new();
        let (_, _, written) = write_group_as(columns, [[Ok(Revised(rows))]], FileSpec { identity: &identity, version: Some(1), ceiling: None, format: LOGICAL_FORMAT_VERSION }, &mut bytes, Some(MemoryBudget::new(1 << 28).reserve(0).unwrap()), BuildMode::Postings)?;
        let encoded = written.unwrap().encode();
        let locator = TreeLocator::decode(&encoded.text).unwrap();
        let range = locator.root.range()?;
        run.digest = Some(Sha256::digest(&bytes).to_vec());
        run.file_size = Some(encoded.length as i64);
        run.locator = Some(encoded.text.into_bytes());
        let producer: rtdb_columnar::object_keys::PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        run.object = Some(producer.history_name().into());
        Ok((slug, run, bytes, range.start as usize..range.end as usize))
    }

    #[tokio::test]
    async fn a_warm_logical_tree_reuse_checks_identity() -> Result<()> {
        let columns = ["body".to_owned()];
        let (slug, mut run, _, _) = logical_run(&columns)?;
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let runtime = crate::SearchRuntime::with_logical_search(1 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);

        let opened = runtime.logical_file(&storage, &slug, &run, &columns).await?;
        let warm = runtime.logical_file(&storage, &slug, &run, &columns).await?;
        assert!(Arc::ptr_eq(&opened, &warm));
        run.rebuild = Some(1);
        let mismatched = runtime.logical_file(&storage, &slug, &run, &columns).await;
        assert_eq!(mismatched.err().unwrap().code, "rtdb.search/corrupt-file");
        Ok(())
    }

    #[tokio::test]
    async fn a_logical_root_is_read_from_the_stored_object_and_a_fresh_read_takes_its_replacement() -> Result<()> {
        let columns = ["body".to_owned()];
        let (slug, run, bytes, range) = logical_run(&columns)?;
        let store = Arc::new(MemoryStore::default());
        let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20, &rtdb_testkit::TestHostClock));
        let runtime = crate::SearchRuntime::with_logical_search(1 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        let key = ObjectKey::new(run.object_key()?)?;

        let mut corrupted = bytes.clone();
        corrupted[range.start] ^= 1;
        store.put(&key, corrupted.into()).await?;
        let opened = runtime.logical_file(&storage, &slug, &run, &columns).await;
        assert_eq!(opened.err().unwrap().code, "rtdb.search/corrupt-file");
        store.delete(&key).await?;
        store.put(&key, bytes.clone().into()).await?;
        runtime.open_logical(&storage, &slug, &run, &columns, true).await?;

        let constrained = crate::SearchRuntime::with_logical_search(0, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        constrained.logical_file(&storage, &slug, &run, &columns).await?;
        Ok(())
    }

    #[test]
    fn a_locator_names_its_root_by_position_alone() -> Result<()> {
        let columns = ["body".to_owned()];
        let (_, run, bytes, range) = logical_run(&columns)?;
        let text = std::str::from_utf8(run.locator()).unwrap();
        assert_eq!(text, format!("v16:{}:{}:{}:{}", bytes.len(), range.start, TreeLocator::decode(text).unwrap().root.metadata,
            TreeLocator::decode(text).unwrap().root.body));
        assert!(!locator_reveals_terms(text));
        let root_digest: [u8; 32] = Sha256::digest(&bytes[range]).into();
        assert!(locator_reveals_terms(&format!("{text}:{}", root_digest.iter().map(|byte| format!("{byte:02x}")).collect::<String>())));
        assert_eq!(TreeLocator::decode(&format!("{text}:00")), None, "a locator carrying more than its root's position is refused");
        Ok(())
    }

    #[test]
    fn two_trees_differing_only_in_a_term_record_the_same_stats() -> Result<()> {
        use super::super::{BuildMode, SearchRow, write_group_as};

        let columns = ["body".to_owned()];
        let stats = |term: &str| -> Result<Vec<u8>> {
            let rows = vec![SearchRow {
                position: None, identity: None, iid: [1; 16], system_from: 1, valid_from: 0, valid_to: i64::MAX,
                op: EventOp::Put, values: vec![Some(tokens(term))],
            }];
            let mut bytes = Vec::new();
            let (sections, _, written) = write_group_as(&columns, [[Ok(rows)]], FileSpec { identity: "erased", version: Some(1), ceiling: None, format: PACKED_FORMAT_VERSION }, &mut bytes, Some(MemoryBudget::new(1 << 28).reserve(0).unwrap()), BuildMode::Combined)?;
            super::super::encode_tree_stats(&sections, written.unwrap().encode().text)
        };
        let erased = stats("salary")?;
        assert!(!erased.windows(b"salary".len()).any(|window| window == b"salary"));
        assert_eq!(erased, stats("salarz")?, "a leaf page's record confirms no guess at an erased term");
        Ok(())
    }

    #[tokio::test]
    async fn term_routing_reports_corruption_below_a_warm_ancestor() -> Result<()> {
        let key = term_key(0, "invoice");
        let child = |page| Child { lower: key.clone(), upper: key.clone(), page };
        let mut bytes = Vec::new();
        let mut writer = Writer::new(&mut bytes, TREE_FORMAT_VERSION)?;
        let leaf = writer.page([])?;
        let lower = write_directory(&mut writer, vec![child(leaf)])?.page;
        let root = write_directory(&mut writer, vec![child(lower)])?.page;
        writer.finish()?;
        bytes[lower.range()?.start as usize] ^= 1;
        let length = bytes.len();
        let pool = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), length, &rtdb_testkit::TestHostClock));
        let owner = PageOwner::new(&pool, ObjectKey::new("search/corrupt-term-directory")?, Arc::new(PageCache::new(length)));
        let source = PageSource::Local { bytes: Buffer::from_vec(bytes), owner: Some(owner) };
        let reader = TreeReader::new(source, length as u64, TREE_FORMAT_VERSION, MemoryBudget::new(1 << 20));
        reader.page(root, PageKind::Directory).await?;
        let tree = TreeFile {
            reader,
            root: RecordBatch::new_empty(Arc::clone(super::super::layout::schema(TREE_FORMAT_VERSION))),
            directories: BTreeMap::from([(TERM, DirectoryRef { page: root, height: 2 })]),
            routes: BTreeMap::new(),
            format: TREE_FORMAT_VERSION,
        };
        let names = ["invoice".to_owned()];
        let error = tree.term_pages(0, &names).await.unwrap_err();
        assert_eq!(error.code, "rtdb.search/corrupt-file");
        Ok(())
    }

    #[test]
    fn row_run_pages_share_contiguous_buffers_and_preserve_ipc_bytes() -> Result<()> {
        use super::super::{NO_DOC, NULL_DOC};

        let values = UInt32Array::from(vec![99, 80, 10, NO_DOC, 12, 20, NULL_DOC, 22, 23, 90, 99]);
        let source = |lengths| {
            let item = item_of(&Table::RowRuns.fields()[0]);
            Table::RowRuns.array(vec![list(Arc::new(values.slice(1, 9)), lengths, item)?])
        };
        let uneven = source([1, 3, 4, 1])?;
        let even = source([1, 3, 3, 2])?;
        let cases = [
            (uneven.slice(1, 1), 1, 2, Some(2), false),
            (uneven.slice(1, 1), 0, 3, Some(1), true),
            (even.slice(1, 2), 0, 3, Some(1), true),
            (uneven.slice(1, 2), 0, 3, Some(1), false),
            (uneven.slice(1, 2), 1, 2, None, false),
        ];
        let encode = |row_runs| -> Result<(PageRef, Vec<u8>)> {
            let mut bytes = Vec::new();
            let mut writer = Writer::new(&mut bytes, PACKED_FORMAT_VERSION)?;
            let page = writer.page([(Table::RowRuns, row_runs)])?;
            writer.finish()?;
            Ok((page, bytes))
        };
        for (input, start, len, shared_at, shares_list) in cases {
            let page = row_runs_for_page(&input, start, len)?;
            let input_list = input.column(0).as_list::<i64>();
            let page_list = page.column(0).as_list::<i64>();
            assert_eq!(Arc::ptr_eq(input.column(0), page.column(0)), shares_list);
            let first = page_list.value_offsets()[0] as usize;
            let child = page_list.values().as_primitive::<UInt32Type>().values();
            let source_values = input_list.values().as_primitive::<UInt32Type>().values();
            if let Some(offset) = shared_at {
                assert_eq!(child[first..].as_ptr(), source_values[offset..].as_ptr());
            } else {
                assert_ne!(child.as_ptr(), source_values[2..].as_ptr());
                assert_eq!(child.len(), len * input_list.len());
            }

            let mut copied = Vec::new();
            for field in 0..input_list.len() {
                let child = input_list.value(field);
                let child = child.as_primitive::<UInt32Type>().values();
                copied.extend_from_slice(&child[start..start + len]);
            }
            let item = item_of(&Table::RowRuns.fields()[0]);
            let reference = Table::RowRuns.array(vec![list(Arc::new(UInt32Array::from(copied)),
                std::iter::repeat_n(len, input_list.len()), item)?])?;
            assert_eq!(encode(page)?, encode(reference)?);
        }
        assert!(row_runs_for_page(&uneven.slice(1, 2), 1, 3).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn root_routes_by_term_and_iid_and_preserves_canonical_scores() {
        let columns = ["body".to_owned()];
        let mut rows: Vec<_> = (0..8192).map(|id| {
            let identity = EntityId::Integer(id);
            let iid = rtdb_testkit::keys::lineage_keys().table(&rtdb_value::id::TableRef::new("public", "docs")).of(&identity).0;
            super::super::SearchRow { position: None, iid, identity: Some(identity), system_from: 1, valid_from: 0,
                valid_to: i64::MAX, op: EventOp::Put, values: vec![Some(tokens(if id % 2 == 0 { "report audit audit" }
                    else { "report audit about the library" }))] }
        }).collect();
        rows.sort_unstable_by_key(|row| row.iid);
        let mut file = tempfile::tempfile().unwrap();
        super::super::write::write_group(&columns, [[Ok(rows.clone())]], FileSpec { identity: "tree", version: Some(42), ceiling: None, format: TREE_FORMAT_VERSION }, &mut file, Some(MemoryBudget::new(1 << 28).reserve(0).unwrap())).unwrap();
        let encoded = EncodedTreeLocator::read(&mut file, TREE_FORMAT_VERSION).unwrap();
        let locator = TreeLocator::decode(&encoded.text).unwrap();
        assert_eq!(locator.encode(), encoded.text);
        file.rewind().unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        let tree = Arc::new(TreeFile::local(Buffer::from_vec(bytes), None, &locator, &columns, "tree", 42, MemoryBudget::new(64 << 20)).await.unwrap());
        let found = tree.events(rows[900].iid).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].system_from, 1);
        assert!(tree.events([0xff; 16]).await.unwrap().is_empty());

        let matching = Query::parse("report");
        let scoring = Query::parse("audit");
        let bounds = TemporalBounds { valid_time: Interval::at(Timestamp(2)).unwrap(), system_time: Interval::at(Timestamp(2)).unwrap() };
        let scorer = Arc::new(Scorer::new(scoring.clone(), rtdb_text::Statistics::Unit)).for_ranking().unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let mut rank = super::super::TreeRanked::open(Arc::clone(&tree), 0, &matching, &scorer, bounds,
            super::super::TreeRankOrder::Integer, &memory).await.unwrap();
        assert_eq!(rank.bound().unwrap().integer_id(), Some(0));
        let mut actual = BTreeMap::new();
        while rank.bound().is_some() {
            for hit in rank.expand(None, &mut 0).await.unwrap() { actual.insert(hit.iid.0, hit.key.score.to_bits()); }
        }
        let flat = super::super::build_search_file(&columns, &rows, "flat").unwrap();
        let flat = super::super::SearchFile::open(flat, &columns).unwrap();
        let expected = flat.scored("body", &matching, &scoring, bounds).unwrap().into_iter()
            .map(|(doc, score)| (doc.iid, score.to_bits())).collect::<BTreeMap<_, _>>();
        assert_eq!(actual.len(), rows.len());
        assert_eq!(actual, expected);
        let exact = tree.exact(&columns, 0, &[&matching, &scoring], false, &MemoryBudget::new(32 << 20)).await.unwrap();
        let scored = exact.scored("body", &matching, &scoring, bounds).unwrap().into_iter()
            .map(|(doc, score)| (doc.iid, score.to_bits())).collect::<BTreeMap<_, _>>();
        assert_eq!(scored, expected);
    }

    #[tokio::test]
    async fn sparse_phrase_answers_skip_unrelated_documents_but_corpus_requires_them() -> Result<()> {
        let columns = ["body".to_owned()];
        let iid = |id: u32| {
            let mut iid = [0u8; 16];
            iid[..4].copy_from_slice(&id.to_be_bytes());
            iid
        };
        let rows = (0..1026).map(|id| super::super::SearchRow {
            position: None, iid: iid(id), identity: None, system_from: 1, valid_from: 0, valid_to: i64::MAX,
            op: EventOp::Put, values: vec![match id {
                0 => Some(tokens("overdue invoice")),
                1 => Some(tokens("invoice overdue")),
                1025 => None,
                _ => Some(tokens("unrelated")),
            }],
        }).collect::<Vec<_>>();
        let mut file = tempfile::tempfile().unwrap();
        super::super::write::write_group(&columns, [[Ok(rows)]], FileSpec { identity: "sparse", version: Some(1), ceiling: None, format: PACKED_FORMAT_VERSION }, &mut file, Some(MemoryBudget::new(1 << 28).reserve(0).unwrap()))?;
        let encoded = EncodedTreeLocator::read(&mut file, PACKED_FORMAT_VERSION)?;
        let locator = TreeLocator::decode(&encoded.text).unwrap();
        file.rewind().unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        let tree = TreeFile::local(Buffer::from_vec(bytes.clone()), None, &locator, &columns, "sparse", 1, MemoryBudget::new(64 << 20)).await?;
        let skipped = tree.page_reference_for_test(DOCUMENT, &ordinal(DOCUMENT_ROWS)).await?.unwrap();
        bytes[skipped.range()?.start as usize] ^= 1;
        let tree = TreeFile::local(Buffer::from_vec(bytes), None, &locator, &columns, "sparse", 1, MemoryBudget::new(64 << 20)).await?;
        let query = Query::parse("\"overdue invoice\"");
        let memory = MemoryBudget::new(16 << 20);
        let exact = Arc::new(tree.exact(&columns, 0, &[&query], false, &memory).await?);
        let bounds = TemporalBounds { valid_time: Interval::at(Timestamp(2))?, system_time: Interval::at(Timestamp(2))? };
        assert_eq!(exact.matches("body", &query, bounds)?.iter().map(|doc| doc.iid).collect::<Vec<_>>(), [iid(0)]);
        assert_eq!(exact.events(&iid(1024))?.len(), 1);
        let set = Arc::new(exact.match_set("body", &query, memory.reserve(exact.match_all_bytes())?)?);
        let member = set.member(0)?;
        use rtdb_query_scan::FileMatches;
        assert_eq!(member.value(0, 0)?, Some(true));
        assert_eq!(member.value(0, 1)?, Some(false));
        assert_eq!(member.value(0, 1024)?, Some(false));
        assert_eq!(member.value(0, 1025)?, None);
        let absent = Query::parse("missing");
        let visibility = tree.exact(&columns, 0, &[&absent], false, &memory).await?;
        assert_eq!(visibility.events(&iid(1024))?.len(), 1);
        assert!(visibility.matches("body", &absent, bounds)?.is_empty());
        let corpus = tree.exact(&columns, 0, &[&query], true, &memory).await;
        assert_eq!(corpus.err().unwrap().code, "rtdb.search/corrupt-file");
        Ok(())
    }

    #[tokio::test]
    async fn a_pack_authenticates_its_routes_and_finds_versions_in_both_members() {
        let columns = ["body".to_owned()];
        let row = |iid, system_from, op, value: Option<&str>| super::super::SearchRow {
            position: None,
            identity: None, iid: [iid; 16], system_from, valid_from: 0, valid_to: i64::MAX,
            op, values: vec![value.map(tokens)],
        };
        let mut file = tempfile::tempfile().unwrap();
        let newer = super::super::SearchRow {
            position: Some(rtdb_value::time::EventPosition { transaction: rtdb_value::position::TxId(10), ordinal: 0 }),
            ..row(1, 2, EventOp::Delete, None)
        };
        let older = super::super::SearchRow {
            position: Some(rtdb_value::time::EventPosition { transaction: rtdb_value::position::TxId(9), ordinal: 0 }),
            ..row(1, 2, EventOp::Put, Some("audit report"))
        };
        let expected = [newer.position, older.position];
        let members = [
            vec![Ok(vec![newer]), Ok(vec![older])],
            vec![Ok(vec![row(9, 2, EventOp::Put, Some("separate report"))])],
        ];
        let (_, _, tree) = super::super::write_group_as(&columns, members, FileSpec { identity: "pack", version: Some(1), ceiling: None, format: PACKED_FORMAT_VERSION }, &mut file, Some(MemoryBudget::new(1 << 28).reserve(0).unwrap()), super::super::BuildMode::Combined).unwrap();
        let encoded = tree.unwrap().encode();
        let readback = EncodedTreeLocator::read(&mut file, PACKED_FORMAT_VERSION).unwrap();
        assert_eq!((encoded.length, &encoded.text), (readback.length, &readback.text));
        let locator = TreeLocator::decode(&encoded.text).unwrap();
        assert_eq!(locator.encode(), encoded.text);

        file.rewind().unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        let bytes = Buffer::from_vec(bytes);
        let tree = TreeFile::local(bytes, None, &locator, &columns, "pack", 1, MemoryBudget::new(64 << 20)).await.unwrap();
        tree.verify().await.unwrap();
        let first = Iid([1; 16]);
        let second = Iid([9; 16]);
        let queried = BTreeSet::from([first, second, Iid([5; 16])]);
        let budget = MemoryBudget::new(1 << 20);
        let (versions, _charge) = tree.versions(&queried, 0, &budget).await.unwrap();
        assert_eq!(versions.len(), 2);
        let first = &versions[&first];
        assert_eq!(first.iter().map(|event| (event.header.system_from, event.member, event.page, event.row)).collect::<Vec<_>>(),
            [(Timestamp(2), 0, 0, 0), (Timestamp(2), 0, 1, 0)]);
        assert_eq!(first.iter().map(|event| event.header.position).collect::<Vec<_>>(), expected);
        assert_eq!(first.iter().map(|event| event.document.is_some()).collect::<Vec<_>>(), [false, false]);
        let second = &versions[&second][0];
        assert_eq!((second.member, second.page, second.row), (1, 0, 0));
    }

    #[tokio::test]
    async fn history_preserves_field_revisions_for_versions_across_visibility_pages() -> Result<()> {
        use super::super::{BuildMode, IndexedRow, SearchPage, write_group_as};
        use rtdb_value::{time::EventPosition, position::TxId};

        struct HistoryRows(std::ops::Range<u32>);

        fn header(row: u32) -> EventHeader {
            let mut iid = [0; 16];
            iid[..4].copy_from_slice(&((row + 1) / 2).to_be_bytes());
            EventHeader {
                position: Some(EventPosition { transaction: TxId(i64::from(row) + 1), ordinal: 0 }),
                iid: Iid(iid),
                system_from: Timestamp(10_000 - i64::from(row)),
                commit_position: row,
                valid_time: Interval::ALL,
                op: EventOp::Put,
            }
        }

        impl SearchPage for HistoryRows {
            fn len(&self) -> usize { self.0.len() }

            fn row(&mut self, index: usize, columns: &[String]) -> Result<IndexedRow<'_>> {
                let row = self.0.start + index as u32;
                let revisions = [Some([row as u8; 32]), (row % 2 == 0).then_some([42; 32])];
                Ok(IndexedRow { header: header(row), key: None, sql_id: None, values: Vec::new(),
                    revisions: revisions[..columns.len()].to_vec() })
            }
        }

        let all_columns = ["body".to_owned(), "title".to_owned()];
        let before = EVENT_ROWS as u32 - 1;
        let after = before + 1;
        let iid = header(before).iid;
        let queried = BTreeSet::from([iid]);
        let budget = MemoryBudget::new(1 << 20);
        for field_count in [1, 2] {
            let columns = &all_columns[..field_count];
            let mut file = tempfile::tempfile().map_err(fault)?;
            let members = [[Ok(HistoryRows(0..before)), Ok(HistoryRows(before..after + 2))]];
            write_group_as(columns, members, FileSpec { identity: "history", version: Some(1), ceiling: None, format: LOGICAL_FORMAT_VERSION }, &mut file, Some(MemoryBudget::new(1 << 28).reserve(0).unwrap()), BuildMode::History)?;
            let encoded = EncodedTreeLocator::read(&mut file, LOGICAL_FORMAT_VERSION)?;
            let locator = TreeLocator::decode(&encoded.text).unwrap();
            file.rewind().map_err(fault)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).map_err(fault)?;
            let tree = TreeFile::local(Buffer::from_vec(bytes), None, &locator, columns, "history", 1, MemoryBudget::new(64 << 20)).await?;
            tree.verify().await?;
            let page_sizes = tree.all(VISIBILITY).await?.iter().map(|batch| table(batch, Table::Events).len()).collect::<Vec<_>>();
            assert_eq!(page_sizes, [EVENT_ROWS, 2]);

            let expected = [[Some([before as u8; 32]), Some([after as u8; 32])], [None, Some([42; 32])]];
            for (field, [first_revision, second_revision]) in expected.into_iter().take(field_count).enumerate() {
                let (versions, _charge) = tree.versions(&queried, field, &budget).await?;
                let versions = versions[&iid].iter().map(|event| {
                    (event.header.version(), event.member, event.page, event.row, event.revision)
                }).collect::<Vec<_>>();
                assert_eq!(versions, [
                    (header(before).version(), 0, 1, 0, first_revision),
                    (header(after).version(), 0, 1, 1, second_revision),
                ]);
            }
        }
        Ok(())
    }
}
