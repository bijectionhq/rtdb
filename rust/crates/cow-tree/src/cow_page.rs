//! The stored pages of a copy-on-write tree and the references to them.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cow_page_step;

use std::{
    ops::Range,
    sync::{Arc, LazyLock},
};

use arrow_array::{
    Array, BinaryArray, FixedSizeBinaryArray, RecordBatch, UInt64Array,
    builder::{BinaryBuilder, FixedSizeBinaryBuilder, UInt64Builder},
};
use arrow_buffer::{Buffer, OffsetBuffer};
use rtdb_arrow_ipc::{
    MetadataVersion,
    reader::read_record_batch,
    writer::FileWriter,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use rtdb_value::{codec::Committed, error::{Anomaly, Result}, framing::Framing};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_storage_encoding::object::PhysicalObjectName;

use rtdb_budget::prefetch::prefetch_read_l1;
use rtdb_ipc::{arrow_tail::footer_in, block_header, file_block};
use rtdb_storage_encoding::field;

use crate::Keys;

#[allow(clippy::indexing_slicing, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reference;
pub use reference::{MAX_PAGE_BYTES, ROOT_REF_FIXED_BYTES};
use reference::{Invalid, Reference};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_range;
use page_range::in_order;

pub const MAX_LEAF_ROWS: usize = 2048;
pub const MAX_FANOUT: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PageDigest(pub [u8; 32]);

/// Integrity metadata for a page before its storage address is allocated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageDescriptor {
    pub digest: PageDigest,
    pub length: u64,
    pub height: u8,
}

impl PageDescriptor {
    /// Describes the page that `bytes` are, `height` above the leaves.
    pub fn of(bytes: &[u8], height: u8) -> Result<Self> {
        let page = Self { digest: digest(bytes), length: bytes.len() as u64, height };
        page.validate()?;
        Ok(page)
    }

    pub fn validate(&self) -> Result<()> {
        validate_reference(self.height, self.length)
    }
}

/// What a page reference states.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootParts {
    pub address: PhysicalObjectName,
    pub digest: PageDigest,
    pub length: u64,
    pub height: u8,
    pub summary: Vec<u8>,
}

/// A page reference whose height, length and database id are ones that [`Self::decode`] admits, so what [`Self::encode`]
/// stores is always read again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootRef(RootParts);

impl std::ops::Deref for RootRef {
    type Target = RootParts;
    fn deref(&self) -> &RootParts { &self.0 }
}

impl TryFrom<RootParts> for RootRef {
    type Error = Anomaly;
    fn try_from(parts: RootParts) -> Result<Self> {
        validate_reference(parts.height, parts.length)?;
        if !reference::valid_database(parts.address.database_id.as_bytes()) {
            return Err(invalid_reference(Invalid::Database));
        }
        Ok(Self(parts))
    }
}

impl RootRef {
    /// The reference to `page` at `address`, with an empty summary.
    pub fn at(address: PhysicalObjectName, page: PageDescriptor) -> Result<Self> {
        RootParts { address, digest: page.digest, length: page.length, height: page.height, summary: Vec::new() }.try_into()
    }

    pub fn with_summary(self, summary: Vec<u8>) -> Self { Self(RootParts { summary, ..self.0 }) }

    pub fn descriptor(&self) -> PageDescriptor {
        PageDescriptor {
            digest: self.digest,
            length: self.length,
            height: self.height,
        }
    }

    pub fn object_key(&self) -> String {
        self.address.to_string()
    }

    pub fn encode(&self) -> Vec<u8> {
        let header = stored::Header {
            magic: *reference::MAGIC,
            allocation: allocation(self.address),
            digest: self.digest.0,
            length: self.length,
            height: [self.height],
        };
        Reference { header, summary: &self.summary }.encode()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let Reference { header, summary } = reference::decode(bytes).map_err(invalid_reference)?;
        let [height] = header.height;
        Ok(Self(RootParts {
            address: address(&header.allocation),
            digest: PageDigest(header.digest),
            length: header.length,
            height,
            summary: summary.to_vec(),
        }))
    }
}

fn allocation(name: PhysicalObjectName) -> stored::Allocation {
    stored::Allocation { database: *name.database_id.as_bytes(), sequence: name.sequence }
}

fn address(allocation: &stored::Allocation) -> PhysicalObjectName {
    PhysicalObjectName { database_id: Uuid::from_bytes(allocation.database), sequence: allocation.sequence }
}

fn decode_allocation(bytes: &[u8]) -> Result<PhysicalObjectName> {
    Ok(address(&reference::open_allocation(bytes).map_err(invalid_reference)?))
}

fn invalid_reference(error: Invalid) -> Anomaly { invalid(reason(error)) }

fn reason(error: Invalid) -> &'static str {
    match error {
        Invalid::Magic => "Invalid root encoding",
        Invalid::AddressWidth => "Invalid page allocation address width",
        Invalid::Database => "Invalid page allocation database id",
        Invalid::Truncated => "Truncated page reference",
        Invalid::Limits => "Page reference exceeds the tree limits",
    }
}

fn validate_reference(height: u8, length: u64) -> Result<()> {
    if !reference::in_bounds(height, length) {
        return Err(invalid_reference(Invalid::Limits));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Copy)]
pub(super) struct RowRef<'a> {
    pub(super) key: &'a [u8],
    pub(super) value: &'a [u8],
}

impl RowRef<'_> {
    pub(super) fn into_owned(self) -> Row {
        Row { key: self.key.to_vec(), value: self.value.to_vec() }
    }
}

/// The encoder reads the cells, then the parent takes just the boundary keys.
pub(super) trait LeafEntry {
    fn cells(&self) -> RowRef<'_>;
    fn into_key(self) -> Vec<u8>;
}

impl LeafEntry for Row {
    fn cells(&self) -> RowRef<'_> { RowRef { key: &self.key, value: &self.value } }
    fn into_key(self) -> Vec<u8> { self.key }
}

pub(super) fn leaf_fences(rows: Vec<impl LeafEntry>) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut rows = rows.into_iter();
    let first = rows.next().ok_or_else(|| invalid("A page must hold a row"))?.into_key();
    let last = rows.next_back().map_or_else(|| first.clone(), LeafEntry::into_key);
    Ok((first, last))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    pub first: Vec<u8>,
    pub last: Vec<u8>,
    pub root: RootRef,
}

pub(super) type ChildFences<'a> = (&'a [u8], &'a [u8]);

impl Edge {
    pub(super) fn fences(&self) -> ChildFences<'_> {
        (&self.first, &self.last)
    }
}

pub enum Page {
    Leaf(Vec<Row>),
    Branch(Vec<Edge>),
}

impl Page {
    /// The first and the last key. An empty page has none, and is refused.
    pub fn into_fences(self) -> Result<(Vec<u8>, Vec<u8>)> {
        match self {
            Self::Leaf(rows) => leaf_fences(rows),
            Self::Branch(edges) => {
                let mut edges = edges.into_iter();
                let first = edges.next().ok_or_else(|| invalid("A page must hold a row"))?;
                Ok((first.first, edges.next_back().map_or(first.last, |edge| edge.last)))
            }
        }
    }

    /// Refuses what a reader of a page of `height` refuses, and a page whose cells alone pass the page limit.
    #[allow(clippy::indexing_slicing, reason = "`in_order` asks for the rows below the count that it gets.")]
    fn checked_columns(&self, height: u8) -> Result<Vec<Arc<dyn Array>>> {
        self.check_height(height)?;
        match self {
            Self::Leaf(rows) => checked_leaf_columns(rows),
            Self::Branch(edges) => {
                if !in_order(edges.len(), |row| (edges[row].first.as_slice(), edges[row].last.as_slice())) { return Err(branch_order()); }
                let (firsts, lasts, summaries) = edges.iter().fold((0usize, 0usize, 0usize), |(firsts, lasts, summaries), edge| {
                    (
                        firsts.saturating_add(edge.first.len()),
                        lasts.saturating_add(edge.last.len()),
                        summaries.saturating_add(edge.root.summary.len()),
                    )
                });
                check_capacity(height, edges.len(), firsts.saturating_add(lasts).saturating_add(summaries))?;
                branch_columns(edges, firsts, lasts, summaries)
            }
        }
    }

    fn check_height(&self, height: u8) -> Result<()> {
        let valid = match self {
            Self::Leaf(_) => cow_page_step::is_leaf(height),
            Self::Branch(edges) => edges.iter().all(|edge| cow_page_step::child_of(edge.root.height, height)),
        };
        if !valid { return Err(invalid("A page does not hold what its height names")); }
        Ok(())
    }
}

fn check_capacity(height: u8, rows: usize, bytes: usize) -> Result<()> {
    if !cow_page_step::valid_rows(rows, max_rows(height)) { return Err(invalid("Invalid Arrow page rows")); }
    if !cow_page_step::cell_bytes_fit(bytes as u64, MAX_PAGE_BYTES) { return Err(invalid("Page exceeds maximum encoded size")); }
    Ok(())
}

/// The most rows a page of `height` holds.
fn max_rows(height: u8) -> usize { cow_page_step::row_limit(height, MAX_LEAF_ROWS, MAX_FANOUT) }

fn leaf_order() -> Anomaly { invalid("Leaf keys are out of order") }
fn branch_order() -> Anomaly { invalid("Branch fences overlap or are out of order") }

fn schema(height: u8) -> &'static SchemaRef {
    static LEAF: LazyLock<SchemaRef> = LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Binary, false),
            Field::new("value", DataType::Binary, false),
        ]))
    });
    static BRANCH: LazyLock<SchemaRef> = LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("first_key", DataType::Binary, false),
            Field::new("last_key", DataType::Binary, false),
            Field::new("digest", DataType::FixedSizeBinary(32), false),
            Field::new("length", DataType::UInt64, false),
            Field::new("summary", DataType::Binary, false),
            Field::new("allocation", DataType::Binary, false),
        ]))
    });
    if cow_page_step::is_leaf(height) { &LEAF } else { &BRANCH }
}

/// The stored form of `page` and its description. A page that [`decode_referenced`] would refuse is refused here.
pub fn encode(page: &Page, height: u8) -> Result<(PageDescriptor, Bytes)> {
    encode_columns(page.checked_columns(height)?, height)
}

pub(super) fn encode_leaf(rows: &[impl LeafEntry]) -> Result<(PageDescriptor, Bytes)> {
    encode_columns(checked_leaf_columns(rows)?, 0)
}

fn encode_columns(columns: Vec<Arc<dyn Array>>, height: u8) -> Result<(PageDescriptor, Bytes)> {
    let schema = Arc::clone(schema(height));
    let batch = RecordBatch::try_new(schema.clone(), columns).map_err(|error| invalid(error.to_string()))?;
    // The columns were built here and have no null, so nothing has to be copied.
    if !rtdb_columnar::page_holds_only_rows(&batch)? { return Err(invalid("A page holds more than its rows")); }
    encode_batch(batch, schema, height)
}

fn encode_batch(batch: RecordBatch, schema: SchemaRef, height: u8) -> Result<(PageDescriptor, Bytes)> {
    let mut bytes = Vec::new();
    {
        let mut writer = FileWriter::try_new(&mut bytes, &schema).map_err(|error| invalid(error.to_string()))?;
        writer.write(&batch).map_err(|error| invalid(error.to_string()))?;
        writer.finish().map_err(|error| invalid(error.to_string()))?;
    }
    Ok((PageDescriptor::of(&bytes, height)?, bytes.into()))
}

#[allow(clippy::indexing_slicing, reason = "`in_order` asks for the rows below the count that it gets.")]
fn checked_leaf_columns(rows: &[impl LeafEntry]) -> Result<Vec<Arc<dyn Array>>> {
    if !in_order(rows.len(), |row| {
        let key = rows[row].cells().key;
        (key, key)
    }) { return Err(leaf_order()); }
    let (key_bytes, value_bytes) = rows.iter().fold((0usize, 0usize), |(keys, values), row| {
        let row = row.cells();
        (keys.saturating_add(row.key.len()), values.saturating_add(row.value.len()))
    });
    check_capacity(0, rows.len(), key_bytes.saturating_add(value_bytes))?;
    let mut keys = BinaryBuilder::with_capacity(rows.len(), key_bytes);
    let mut values = BinaryBuilder::with_capacity(rows.len(), value_bytes);
    for row in rows {
        let row = row.cells();
        keys.append_value(row.key);
        values.append_value(row.value);
    }
    Ok(vec![Arc::new(keys.finish()), Arc::new(values.finish())])
}

fn branch_columns(
    edges: &[Edge], first_bytes: usize, last_bytes: usize, summary_bytes: usize,
) -> Result<Vec<Arc<dyn Array>>> {
    let count = edges.len();
    let mut firsts = BinaryBuilder::with_capacity(count, first_bytes);
    let mut lasts = BinaryBuilder::with_capacity(count, last_bytes);
    let mut digests = FixedSizeBinaryBuilder::with_capacity(count, 32);
    let mut lengths = UInt64Builder::with_capacity(count);
    let mut summaries = BinaryBuilder::with_capacity(count, summary_bytes);
    let mut addresses = Framing::new(&[]);
    for edge in edges {
        firsts.append_value(&edge.first);
        lasts.append_value(&edge.last);
        digests.append_value(edge.root.digest.0).map_err(|error| invalid(error.to_string()))?;
        lengths.append_value(edge.root.length);
        summaries.append_value(&edge.root.summary);
        allocation(edge.root.address).commit(&mut addresses);
    }
    let offsets = OffsetBuffer::try_from_repeated_length(reference::ALLOCATION_BYTES, count)
        .map_err(|error| invalid(error.to_string()))?;
    let allocations = BinaryArray::try_new(offsets, Buffer::from_vec(addresses.into_bytes()), None)
        .map_err(|error| invalid(error.to_string()))?;
    Ok(vec![
        Arc::new(firsts.finish()), Arc::new(lasts.finish()), Arc::new(digests.finish()),
        Arc::new(lengths.finish()), Arc::new(summaries.finish()), Arc::new(allocations),
    ])
}

pub enum DecodedPage {
    Leaf(LeafRows),
    Branch(BranchRows),
}

impl DecodedPage {
    pub fn fences(&self) -> (&[u8], &[u8]) {
        match self {
            Self::Leaf(rows) => (rows.keys.value(0), rows.keys.value(rows.keys.len() - 1)),
            Self::Branch(rows) => (rows.firsts.value(0), rows.lasts.value(rows.lasts.len() - 1)),
        }
    }
}

pub struct LeafRows {
    keys: BinaryArray,
    values: BinaryArray,
}

impl LeafRows {
    pub fn row_count(&self) -> usize {
        self.keys.len()
    }

    pub(super) fn key_at(&self, row: usize) -> &[u8] {
        self.keys.value(row)
    }

    fn prefetch(&self, row: usize, end: usize) {
        let Some(next) = cow_page_step::prefetch_row(row, end) else { return };
        if let Some(byte) = self.keys.value(next).first() { prefetch_read_l1(byte); }
        if let Some(byte) = self.values.value(next).first() { prefetch_read_l1(byte); }
    }

    pub(super) fn selected(&self, keys: Keys<'_>) -> Range<usize> {
        let count = self.keys.len();
        let key_at = |row| self.key_at(row);
        match keys {
            Keys::All => 0..count,
            Keys::From(start) => page_range::below(count, key_at, start)..count,
            Keys::In(range) => {
                let (first, end) = page_range::rows_in(count, key_at, &range.start, &range.end);
                first..end
            }
        }
    }

    pub(super) fn row(&self, row: usize) -> RowRef<'_> {
        RowRef { key: self.key_at(row), value: self.values.value(row) }
    }

    pub(super) fn rows(&self, keys: Keys<'_>) -> impl DoubleEndedIterator<Item = RowRef<'_>> + ExactSizeIterator {
        let rows = self.selected(keys);
        let end = rows.end;
        rows.map(move |row| {
            self.prefetch(row, end);
            self.row(row)
        })
    }

    pub fn into_rows(self, range: Option<&Range<Vec<u8>>>) -> Vec<Row> {
        self.rows(range.map_or(Keys::All, Keys::In)).map(RowRef::into_owned).collect()
    }
}

pub struct BranchRows {
    firsts: BinaryArray,
    lasts: BinaryArray,
    digests: Vec<PageDigest>,
    lengths: UInt64Array,
    summaries: BinaryArray,
    addresses: Vec<PhysicalObjectName>,
    child_height: u8,
}

impl BranchRows {
    fn root(&self, row: usize, address: PhysicalObjectName, digest: PageDigest) -> RootRef {
        // `decode` admitted the address, height and length of every row.
        RootRef(RootParts {
            address,
            digest,
            length: self.lengths.value(row),
            height: self.child_height,
            summary: self.summaries.value(row).to_vec(),
        })
    }

    pub(super) fn links<'a>(
        &'a self, keys: Keys<'_>,
    ) -> impl DoubleEndedIterator<Item = (RootRef, ChildFences<'a>)> + ExactSizeIterator {
        // Ordered, disjoint fences make each column ascending.
        // The last key is inclusive, the upper limit on the first key is exclusive.
        let count = self.addresses.len();
        let last_at = |row| self.lasts.value(row);
        let (start, end) = match keys {
            Keys::All => (0, count),
            Keys::From(start) => (page_range::below(count, last_at, start), count),
            Keys::In(range) => page_range::children_in(
                count, |row| self.firsts.value(row), last_at, &range.start, &range.end,
            ),
        };
        self.addresses.iter().zip(&self.digests).enumerate().take(end).skip(start)
            .map(move |(row, (&address, &digest))| {
                let (first, last) = (self.firsts.value(row), self.lasts.value(row));
                if let Keys::In(range) = keys {
                    debug_assert!(page_range::reaches(first, last, &range.start, &range.end));
                }
                (self.root(row, address, digest), (first, last))
            })
    }

    pub(super) fn edges(&self, keys: Keys<'_>) -> impl DoubleEndedIterator<Item = Edge> + ExactSizeIterator {
        self.links(keys).map(|(root, (first, last))| Edge {
            first: first.to_vec(), last: last.to_vec(), root,
        })
    }

    pub fn into_edges(self, range: Option<&Range<Vec<u8>>>) -> Vec<Edge> {
        self.edges(range.map_or(Keys::All, Keys::In)).collect()
    }
}

fn page_layout<'a>(footer: rtdb_arrow_ipc::Footer<'a>, height: u8) -> Result<(SchemaRef, &'a rtdb_arrow_ipc::Block)> {
    let ipc_schema = footer
        .schema()
        .ok_or_else(|| invalid("Arrow footer has no schema"))?;
    if !ipc_schema.endianness().equals_to_target_endianness() {
        return Err(invalid("Arrow file endianness differs from the host"));
    }
    let blocks = footer
        .recordBatches()
        .ok_or_else(|| invalid("Arrow footer has no record batches"))?;
    let expected = schema(height).fields();
    let actual = Arc::new(rtdb_arrow_ipc::convert::checked_schema(ipc_schema).map_err(|error| invalid(error.to_string()))?);
    if !cow_page_step::layout_matches(
        actual.fields() == expected, blocks.len(),
        footer.dictionaries().is_some_and(|dictionaries| !dictionaries.is_empty()),
        !actual.metadata().is_empty(),
    ) {
        return Err(invalid("Unexpected Arrow page layout"));
    }
    Ok((actual, blocks.get(0)))
}

fn page_footer(bytes: &Buffer) -> Result<(rtdb_arrow_ipc::Footer<'_>, usize)> {
    let place = footer_in(bytes).map_err(|error| invalid(error.to_string()))?;
    let footer_start = place.start;
    let data = bytes.get(place).ok_or_else(|| invalid("Arrow footer passes its file"))?;
    let footer = rtdb_arrow_ipc::root_as_footer(data).map_err(|error| invalid(error.to_string()))?;
    Ok((footer, footer_start))
}

fn page_message(bytes: &Buffer, metadata: Range<usize>) -> Result<rtdb_arrow_ipc::Message<'_>> {
    let metadata = bytes.get(metadata).ok_or_else(|| invalid("Arrow block passes its file"))?;
    let range = block_header(metadata).map_err(|error| invalid(error.to_string()))?;
    let header = metadata.get(range).ok_or_else(|| invalid("Arrow block passes its file"))?;
    rtdb_arrow_ipc::root_as_message(header).map_err(|error| invalid(error.to_string()))
}

fn page_spans(block: &rtdb_arrow_ipc::Block, footer_start: usize, total: usize) -> Result<(Range<usize>, Range<usize>)> {
    file_block(block, 8..footer_start as u64)
        .map_err(|error| invalid(error.to_string()))?
        .within(total)
        .ok_or_else(|| invalid("Arrow block passes its file"))
}

fn decode_batch(bytes: Buffer, height: u8) -> Result<RecordBatch> {
    let (footer, footer_start) = page_footer(&bytes)?;
    let (actual, block) = page_layout(footer, height)?;
    let (metadata, body) = page_spans(block, footer_start, bytes.len())?;
    let message = page_message(&bytes, metadata)?;
    if !cow_page_step::block_matches(
        footer.version() == MetadataVersion::V1, message.version() == footer.version(), message.bodyLength(), body.len(),
    ) {
        return Err(invalid("Arrow block differs from its footer"));
    }
    read_page_batch(&bytes, body, actual, message, height)
}

fn check_cells(batch: &RecordBatch) -> Result<()> {
    if batch.columns().iter().any(|column| !cow_page_step::dense_column(column.null_count())) {
        return Err(invalid("Invalid Arrow page rows"));
    }
    Ok(())
}

fn read_page_batch(
    bytes: &Buffer, body: Range<usize>, actual: SchemaRef, message: rtdb_arrow_ipc::Message<'_>, height: u8,
) -> Result<RecordBatch> {
    let batch = message
        .header_as_record_batch()
        .ok_or_else(|| invalid("Missing Arrow batch"))?;
    if !cow_page_step::batch_allowed(
        batch.length(), max_rows(height), batch.variadicBufferCounts().is_some_and(|counts| !counts.is_empty()),
    ) {
        return Err(invalid("Invalid Arrow page rows"));
    }
    for buffer in batch.buffers().into_iter().flatten() {
        let offset = usize::try_from(buffer.offset()).map_err(|error| invalid(error.to_string()))?;
        let length = usize::try_from(buffer.length()).map_err(|error| invalid(error.to_string()))?;
        field::span(offset, length, body.len()).map_err(|_| invalid("Arrow buffer exceeds its message body"))?;
    }
    let body = bytes.slice_with_length(body.start, body.len());
    read_record_batch(&body, batch, actual, &Default::default(), None, &message.version())
    .map_err(|error| invalid(error.to_string()))
}

fn decode(bytes: Bytes, height: u8) -> Result<DecodedPage> {
    let batch = decode_batch(Buffer::from(bytes), height)?;
    check_cells(&batch)?;
    let count = batch.num_rows();
    let binary = |i| binary_column(&batch, i);
    if cow_page_step::is_leaf(height) {
        let (keys, values) = (binary(0)?, binary(1)?);
        if !in_order(count, |row| (keys.value(row), keys.value(row))) { return Err(leaf_order()); }
        return Ok(DecodedPage::Leaf(LeafRows {
            keys: keys.clone(),
            values: values.clone(),
        }));
    }
    decode_branch(&batch, height)
}

fn binary_column(batch: &RecordBatch, index: usize) -> Result<&BinaryArray> {
    batch.column(index).as_any().downcast_ref::<BinaryArray>()
        .ok_or_else(|| invalid("Unexpected Arrow page layout"))
}

fn branch_digests(batch: &RecordBatch) -> Result<Vec<PageDigest>> {
    batch
        .column(2)
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .ok_or_else(|| invalid("Unexpected Arrow page layout"))?
        .iter()
        .map(|digest| digest.and_then(|digest| digest.try_into().ok()).map(PageDigest))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| invalid("Unexpected Arrow page layout"))
}

fn branch_cells(batch: &RecordBatch) -> Result<(&BinaryArray, &BinaryArray, &BinaryArray)> {
    Ok((binary_column(batch, 0)?, binary_column(batch, 1)?, binary_column(batch, 4)?))
}

fn branch_references(batch: &RecordBatch) -> Result<(&UInt64Array, Vec<PhysicalObjectName>)> {
    let lengths = batch.column(3).as_any().downcast_ref::<UInt64Array>()
        .ok_or_else(|| invalid("Unexpected Arrow page layout"))?;
    let allocations = binary_column(batch, 5)?;
    let addresses = (0..batch.num_rows())
        .map(|row| decode_allocation(allocations.value(row)))
        .collect::<Result<Vec<_>>>()?;
    Ok((lengths, addresses))
}

fn decode_branch(batch: &RecordBatch, height: u8) -> Result<DecodedPage> {
    let count = batch.num_rows();
    let (firsts, lasts, summaries) = branch_cells(batch)?;
    let digests = branch_digests(batch)?;
    let (lengths, addresses) = branch_references(batch)?;
    let child_height = cow_page_step::child_height(height);
    if !in_order(count, |row| (firsts.value(row), lasts.value(row))) { return Err(branch_order()); }
    for row in 0..count { validate_reference(child_height, lengths.value(row))?; }
    Ok(DecodedPage::Branch(BranchRows {
        firsts: firsts.clone(),
        lasts: lasts.clone(),
        digests,
        lengths: lengths.clone(),
        summaries: summaries.clone(),
        addresses,
        child_height,
    }))
}

pub fn decode_referenced(bytes: Bytes, root: &RootRef) -> Result<DecodedPage> {
    decode_described(bytes, root.descriptor())
}

fn decode_described(bytes: Bytes, page: PageDescriptor) -> Result<DecodedPage> {
    page.validate()?;
    if bytes.len() as u64 != page.length || digest(&bytes) != page.digest {
        return Err(invalid("Page digest or length differs from its reference"));
    }
    decode(bytes, page.height)
}

/// Returns immediate child references from a page that matches the recorded length, digest and height.
pub fn page_children(bytes: Bytes, page: PageDescriptor) -> Result<Vec<RootRef>> {
    match decode_described(bytes, page)? {
        DecodedPage::Leaf(_) => Ok(Vec::new()),
        DecodedPage::Branch(children) => Ok(children.addresses.iter().zip(&children.digests).enumerate()
            .map(|(row, (&address, &digest))| children.root(row, address, digest)).collect()),
    }
}

pub fn digest(bytes: &[u8]) -> PageDigest {
    PageDigest(Sha256::digest(bytes).into())
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::COW_TREE_ERROR, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::codec::image;

    #[test]
    fn allocated_reference_agrees_with_branch_address() {
        let id = Uuid::from_u128(0x10203040_5060_4780_b090_a0b0c0d0e0f0);
        for database_id in [Uuid::nil(), id] {
            let root = RootRef::try_from(RootParts {
                address: PhysicalObjectName { database_id, sequence: u64::MAX },
                digest: PageDigest([0xab; 32]),
                length: MAX_PAGE_BYTES,
                height: 64,
                summary: vec![0, 255, 0],
            }).unwrap();
            let encoded = root.encode();
            assert_eq!(encoded.len(), ROOT_REF_FIXED_BYTES + root.summary.len());
            assert_eq!(encoded, [
                &b"RTDBCOW2"[..], database_id.as_bytes(), &u64::MAX.to_be_bytes(), &[0xab; 32], &MAX_PAGE_BYTES.to_be_bytes(),
                &[64], &[0, 255, 0],
            ].concat());
            assert_eq!(encoded[8..32], image(&allocation(root.address)));
            assert_eq!(decode_allocation(&encoded[8..32]).unwrap(), root.address);
            assert_eq!(RootRef::decode(&encoded).unwrap(), root);
            assert!((0..ROOT_REF_FIXED_BYTES).all(|end| RootRef::decode(&encoded[..end]).is_err()));
            assert!((0..24).all(|end| decode_allocation(&encoded[8..8 + end]).is_err()));
            assert!(decode_allocation(&encoded[8..33]).is_err());
        }
    }

    #[test]
    fn no_reference_and_no_page_is_built_that_a_reader_refuses() {
        let address = PhysicalObjectName { database_id: Uuid::nil(), sequence: 1 };
        let page = PageDescriptor { digest: PageDigest([1; 32]), length: 1, height: 0 };
        let child = RootRef::at(address, page).unwrap();
        assert!(RootRef::at(address, PageDescriptor { length: 0, ..page }).is_err());
        assert!(RootRef::at(address, PageDescriptor { length: MAX_PAGE_BYTES + 1, ..page }).is_err());
        assert!(RootRef::at(address, PageDescriptor { height: 65, ..page }).is_err());
        assert!(RootRef::at(PhysicalObjectName { database_id: Uuid::from_u128(1), sequence: 1 }, page).is_err());

        let leaf = |keys: &[usize]| Page::Leaf(keys.iter().map(|i| Row { key: key(*i), value: Vec::new() }).collect());
        let branch = |spans: &[(usize, usize)]| Page::Branch(spans.iter()
            .map(|(first, last)| Edge { first: key(*first), last: key(*last), root: child.clone() }).collect());
        let full: Vec<_> = (0..=MAX_LEAF_ROWS).collect();
        for (good, height) in [(leaf(&full[1..]), 0), (branch(&[(0, 0), (1, 3)]), 1)] {
            let (described, bytes) = encode(&good, height).unwrap();
            assert!(decode_described(bytes, described).is_ok());
        }
        for (bad, height) in [
            (leaf(&[]), 0), (leaf(&full), 0), (leaf(&[1, 1]), 0), (leaf(&[2, 1]), 0), (leaf(&[1]), 1),
            (branch(&[]), 1), (branch(&[(1, 0)]), 1), (branch(&[(0, 1), (1, 2)]), 1), (branch(&[(0, 1)]), 0), (branch(&[(0, 1)]), 2),
        ] {
            assert!(encode(&bad, height).is_err());
        }
    }

    #[test]
    fn root_ref_refuses_legacy_digest_magic() {
        let mut bytes = b"RTDBCOW1".to_vec();
        bytes.extend_from_slice(&[1; 32]);
        bytes.extend_from_slice(&64u64.to_be_bytes());
        bytes.push(0);
        assert!(RootRef::decode(&bytes).is_err());
    }

    #[test]
    fn allocated_reference_rejects_a_malformed_database_id() {
        let mut bytes = reference::MAGIC.to_vec();
        bytes.extend_from_slice(&[1; 24]);
        bytes.extend_from_slice(&[1; 32]);
        bytes.extend_from_slice(&64u64.to_be_bytes());
        bytes.push(0);
        assert!(RootRef::decode(&bytes).is_err());
    }

    fn key(i: usize) -> Vec<u8> {
        (i as u32).to_be_bytes().to_vec()
    }

    #[test]
    fn the_writer_uses_the_same_leaf_checks_and_wire_image_as_the_page_codec() {
        for keys in [vec![], vec![7], vec![2, 1], vec![3, 3], vec![1, 4, 8]] {
            let rows: Vec<_> = keys.into_iter().map(|i| Row { key: key(i), value: vec![i as u8; i] }).collect();
            let encoded = encode_leaf(&rows);
            assert_eq!(encoded, encode(&Page::Leaf(rows), 0));
        }
    }

    #[test]
    fn checked_columns_size_leaf_payloads_and_pack_canonical_branch_addresses() {
        let rows: Vec<_> = (0..MAX_LEAF_ROWS).map(|i| Row { key: key(i), value: vec![i as u8; i % 11] }).collect();
        let value_bytes = rows.iter().map(|row| row.value.len()).sum::<usize>();
        let leaf = Page::Leaf(rows);
        let columns = leaf.checked_columns(0).unwrap();
        let batch = RecordBatch::try_new(Arc::clone(schema(0)), columns).unwrap();
        for (index, bytes) in [MAX_LEAF_ROWS * 4, value_bytes].into_iter().enumerate() {
            let column = binary_column(&batch, index).unwrap();
            assert_eq!(column.values().len(), bytes);
            assert_eq!(column.values().capacity(), bytes);
        }

        let edges: Vec<_> = (0..MAX_FANOUT).map(|i| {
            let address = PhysicalObjectName { database_id: Uuid::nil(), sequence: u64::MAX - i as u64 };
            let root = RootRef::at(address, PageDescriptor::of(&[i as u8], 0).unwrap()).unwrap();
            Edge { first: key(i * 3), last: key(i * 3 + 2), root: root.with_summary(vec![i as u8; i]) }
        }).collect();
        let branch = Page::Branch(edges.clone());
        let columns = branch.checked_columns(1).unwrap();
        let batch = RecordBatch::try_new(Arc::clone(schema(1)), columns).unwrap();
        let allocations = binary_column(&batch, 5).unwrap();
        assert_eq!(allocations.values().len(), reference::ALLOCATION_BYTES * MAX_FANOUT);
        for (slot, edge) in edges.iter().enumerate() {
            assert_eq!(allocations.value(slot), image(&allocation(edge.root.address)).as_slice());
        }
        let (descriptor, bytes) = encode(&branch, 1).unwrap();
        let DecodedPage::Branch(rows) = decode_described(bytes, descriptor).unwrap() else { panic!("expected a branch") };
        assert_eq!(rows.into_edges(None), edges);
    }

    #[test]
    fn leaf_ranges_match_a_scan_across_shared_prefixes() {
        let keys: Vec<_> = (0..96u8).map(|i| {
            let mut key = vec![i / 32; 16];
            key.push(i * 2);
            key
        }).collect();
        let rows: Vec<_> = keys.iter().map(|key| Row { key: key.clone(), value: key.clone() }).collect();
        let (_, bytes) = encode(&Page::Leaf(rows.clone()), 0).unwrap();
        for start in [vec![], vec![0; 16], keys[7].clone(), keys[31].clone(), vec![1; 17], vec![2; 16]] {
            let range = start..keys[88].clone();
            let DecodedPage::Leaf(leaf) = decode(bytes.clone(), 0).unwrap() else { panic!("expected leaf") };
            let expected: Vec<_> = rows.iter().filter(|row| range.contains(&row.key)).cloned().collect();
            assert_eq!(leaf.into_rows(Some(&range)), expected);
        }
    }

    #[test]
    fn a_branch_range_leaves_out_only_children_without_a_key_of_it() {
        let address = PhysicalObjectName { database_id: Uuid::nil(), sequence: 1 };
        let child = RootRef::at(address, PageDescriptor { digest: PageDigest([1; 32]), length: 1, height: 0 }).unwrap();
        let spans = [(1usize, 1usize), (3, 5), (8, 9)];
        let edges = spans.map(|(first, last)| Edge { first: key(first), last: key(last), root: child.clone() }).to_vec();
        let (_, bytes) = encode(&Page::Branch(edges), 1).unwrap();
        let DecodedPage::Branch(rows) = decode(bytes.clone(), 1).unwrap() else { panic!("expected a branch") };
        assert_eq!(rows.links(Keys::All).len(), spans.len());
        for (slot, (root, (first, last))) in rows.links(Keys::All).enumerate() {
            assert_eq!(root, child);
            assert_eq!(first.as_ptr(), rows.firsts.value(slot).as_ptr());
            assert_eq!(last.as_ptr(), rows.lasts.value(slot).as_ptr());
        }
        for start in 0..11 {
            let DecodedPage::Branch(rows) = decode(bytes.clone(), 1).unwrap() else { panic!("expected a branch") };
            let lower = key(start);
            let suffix = rows.edges(Keys::From(&lower));
            let expected: Vec<_> = spans.iter().rev().filter(|(_, last)| *last >= start).map(|(first, _)| key(*first)).collect();
            assert_eq!(suffix.len(), expected.len());
            assert_eq!(suffix.rev().map(|edge| edge.first).collect::<Vec<_>>(), expected);
            for end in 0..11 {
                let DecodedPage::Branch(rows) = decode(bytes.clone(), 1).unwrap() else { panic!("expected a branch") };
                let read: Vec<_> = rows.into_edges(Some(&(key(start)..key(end)))).into_iter().map(|edge| edge.first).collect();
                let wanted: Vec<_> = spans.iter().filter(|(first, last)| *last >= start && *first < end).map(|(first, _)| key(*first)).collect();
                assert_eq!(read, wanted, "{start}..{end}");
            }
        }
    }

    #[test]
    fn decoded_leaf_cells_borrow_the_file() {
        let page = Page::Leaf(
            (0..4)
                .map(|i| Row {
                    key: key(i),
                    value: key(i + 10),
                })
                .collect(),
        );
        let (_, bytes) = encode(&page, 0).unwrap();
        let address = bytes.as_ptr() as usize;
        let file = address..address + bytes.len();
        let DecodedPage::Leaf(leaf) = decode(bytes.clone(), 0).unwrap() else {
            panic!("expected a leaf")
        };
        assert!(file.contains(&(leaf.keys.value(1).as_ptr() as usize)));
        assert!(file.contains(&(leaf.values.value(1).as_ptr() as usize)));
        {
            let lower = key(2);
            let mut suffix = leaf.rows(Keys::From(&lower));
            assert_eq!(suffix.len(), 2);
            let first = suffix.next().unwrap();
            assert_eq!(first.key.as_ptr(), leaf.keys.value(2).as_ptr());
            assert_eq!(first.value.as_ptr(), leaf.values.value(2).as_ptr());
            assert_eq!(suffix.next_back().unwrap().key, key(3).as_slice());
            assert_eq!(suffix.len(), 0);
        }
        assert_eq!(leaf.rows(Keys::From(&key(4))).len(), 0);
        assert_eq!(
            leaf.into_rows(Some(&(key(1)..key(3)))),
            [
                Row {
                    key: key(1),
                    value: key(11)
                },
                Row {
                    key: key(2),
                    value: key(12)
                },
            ]
        );
    }

    #[test]
    fn a_retained_file_rejects_a_batch_header_that_exceeds_its_metadata() {
        let page = Page::Leaf(vec![Row {
            key: key(0),
            value: key(1),
        }]);
        let mut bytes = encode(&page, 0).unwrap().1.to_vec();
        let footer = rtdb_arrow_ipc::root_as_footer(&bytes[footer_in(&bytes).unwrap()]).unwrap();
        let start = footer.recordBatches().unwrap().get(0).offset() as usize;
        assert_eq!(&bytes[start..start + 4], &[0xff; 4]);
        bytes[start + 4..start + 8].copy_from_slice(&i32::MAX.to_le_bytes());
        assert!(decode(bytes.into(), 0).is_err());
    }

}
