use std::{collections::BTreeSet, io::{self, Write}, ops::Range, sync::{Arc, LazyLock}};

use arrow_array::{Array, FixedSizeBinaryArray, RecordBatch, cast::AsArray, types::{Int64Type, UInt8Type, UInt32Type}};
use arrow_buffer::{Buffer, bit_chunk_iterator::UnalignedBitChunk};
use arrow_ipc::reader::FileDecoder;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use rtdb_budget::credit::{Credit, try_funded_vec_with_capacity};
use rtdb_columnar::builders::{
    FundedBinaryBuilder, FundedColumnBuilder, FundedFixedSizeBinaryBuilder, FundedInt64Builder,
    FundedNullBufferBuilder, FundedUInt8Builder, FundedUInt32Builder,
};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{algebra::cut, error::{Anomaly, Result}, time::{EventHeader, EventOp, EventOrigin, EventPosition, Interval}, id::Iid, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use tiling::{Fault, Span, Tiling};

use crate::event::EncodedEvent;
use crate::arrow_tail::footer_in;
use crate::field;
use crate::ipc::{funded::sole_grant, read::file_block};
use crate::batch::EventBatch;
use crate::table_keys::{TableSlug, TrieKey};

mod tiling;

const ROOT_MAGIC: &[u8; 8] = b"RTDBHST2";
const ENTRY_BYTES: usize = 88;
const ROWS_PER_RANGE: usize = 2048;
const MAX_ROOT_BYTES: usize = 4 << 20;
const MAX_RANGE_BYTES: usize = 16 << 20;
const REVISION_WIDTH: i32 = 32;

fn schema() -> &'static SchemaRef {
    static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| Arc::new(Schema::new(vec![
        Field::new("iid", DataType::FixedSizeBinary(16), false),
        Field::new("system_from", DataType::Int64, false),
        Field::new("valid_from", DataType::Int64, false),
        Field::new("valid_to", DataType::Int64, false),
        Field::new("op", DataType::UInt8, false),
        Field::new("commit_position", DataType::UInt32, false),
        Field::new("origin", DataType::FixedSizeBinary(EventOrigin::WIDTH), true),
        Field::new("entity_key", DataType::Binary, true),
        Field::new("position", DataType::FixedSizeBinary(EventPosition::WIDTH), true),
    ])));
    &SCHEMA
}

pub fn owner(slug: &TableSlug, trie: &TrieKey) -> [u8; 32] {
    Sha256::digest(format!("rtdb/entity-history/{}/{}", slug.as_str(), trie).as_bytes()).into()
}

#[derive(Clone, Copy)]
pub struct HistoryRoot { pub offset: u64, pub length: u32, digest: [u8; 32] }

impl HistoryRoot {
    pub fn encode(self) -> Vec<u8> {
        [self.offset.to_le_bytes().as_slice(), &self.length.to_le_bytes(), &self.digest].concat()
    }

    pub fn decode(bytes: &[u8], object_size: i64) -> Result<Self> {
        let mut rest = bytes;
        let (Some(offset), Some(length), Some(digest), []) =
            (field::u64_le(&mut rest), field::u32_le(&mut rest), field::array(&mut rest), rest)
        else { return Err(invalid("Entity history root has the wrong length")); };
        if length < 44 || length as usize > MAX_ROOT_BYTES || offset.checked_add(u64::from(length)) != u64::try_from(object_size).ok() {
            return Err(invalid("Entity history root lies outside its object"));
        }
        Ok(Self { offset, length, digest })
    }

    pub fn range(self) -> Range<u64> { self.offset..self.offset + u64::from(self.length) }
}

#[derive(Clone, Copy)]
pub struct HistoryRange {
    pub first: Iid,
    pub last: Iid,
    pub page: u32,
    pub first_row: u32,
    pub rows: u32,
    offset: u64,
    length: u32,
    digest: [u8; 32],
}

impl HistoryRange {
    fn take(entry: &mut &[u8]) -> Option<Self> {
        Some(Self {
            first: Iid(field::array(entry)?),
            last: Iid(field::array(entry)?),
            page: field::u32_le(entry)?,
            first_row: field::u32_le(entry)?,
            rows: field::u32_le(entry)?,
            offset: field::u64_le(entry)?,
            length: field::u32_le(entry)?,
            digest: field::array(entry)?,
        })
    }

    fn span(&self) -> Span {
        Span { page: self.page, first_row: self.first_row, rows: self.rows, offset: self.offset, length: self.length }
    }

    pub fn range(self) -> Range<u64> { self.offset..self.offset + u64::from(self.length) }

    pub fn read(self, bytes: Buffer) -> Result<HistoryPage> {
        let batch = self.read_batch(bytes, schema())?;
        if batch.columns().iter().take(6).any(|array| array.null_count() != 0) {
            return Err(invalid("Entity history contains a null header"));
        }
        Ok(HistoryPage {
            iids: binary(&batch, 0)?.clone(),
            origins: binary(&batch, 6)?.clone(),
            keys: batch.column(7).as_any().downcast_ref::<arrow_array::BinaryArray>().ok_or_else(wrong_layout)?.clone(),
            positions: binary(&batch, 8)?.clone(),
            batch,
        })
    }

    pub fn read_forward(self, bytes: Buffer, columns: usize, column: usize, memory: &Arc<MemoryBudget>) -> Result<ForwardPage> {
        let (footer, footer_length) = self.verified_footer(&bytes)?;
        let column_count = columns.checked_add(2).ok_or_else(wrong_layout)?;
        if column >= columns { return Err(unidentified_event()); }
        let projection = [0, 1, 2 + column];
        let stored = footer_schema(footer)?;
        if stored.fields().map_or(0, |fields| fields.len()) != column_count {
            return Err(wrong_layout());
        }
        let block = batch_block(footer)?;
        let block_bytes = block_slice(&bytes, block)?;
        let selected_bytes = if footer.dictionaries().is_none_or(|blocks| blocks.is_empty()) {
            forward_projection_bytes(block, &block_bytes, column_count, self.rows as usize, &projection)?
        } else {
            None
        };
        let _layout = selected_bytes.map(|_| memory.reserve(footer_length.saturating_mul(16))).transpose()?;
        let decode_bytes = selected_bytes.unwrap_or_else(|| bytes.len().saturating_mul(4));
        let charge = memory.reserve(decode_bytes.saturating_add(4096))?;
        let stored = Arc::new(arrow_ipc::convert::fb_to_schema(stored));
        if !stored.metadata().is_empty()
            || !stored.fields().iter().zip(forward_fields(columns)).all(|(field, expected)| field.as_ref() == &expected) {
            return Err(wrong_layout());
        }
        let decoder = load_decoder(footer, stored, &bytes)?;
        let batch = if selected_bytes.is_some() {
            decode_batch(&decoder.with_projection(projection.to_vec()), block, &block_bytes)?
        } else {
            decode_batch(&decoder, block, &block_bytes)?.project(&projection).map_err(invalid)?
        };
        self.check_rows(&batch)?;
        Ok(ForwardPage { batch, _charge: charge })
    }

    fn read_batch(self, bytes: Buffer, schema: &SchemaRef) -> Result<RecordBatch> {
        let (footer, _) = self.verified_footer(&bytes)?;
        let stored = Arc::new(arrow_ipc::convert::fb_to_schema(footer_schema(footer)?));
        let decoder = load_decoder(footer, Arc::clone(&stored), &bytes)?;
        if stored != *schema { return Err(wrong_layout()); }
        let block = batch_block(footer)?;
        let batch = decode_batch(&decoder, block, &block_slice(&bytes, block)?)?;
        self.check_rows(&batch)?;
        Ok(batch)
    }

    fn verified_footer(self, bytes: &[u8]) -> Result<(arrow_ipc::Footer<'_>, usize)> {
        verify(bytes, self.length, self.digest)?;
        let place = footer_in(bytes).map_err(invalid)?;
        let footer_length = place.len();
        let footer = arrow_ipc::root_as_footer(bytes.get(place).ok_or_else(|| invalid("Arrow footer passes its file"))?)
            .map_err(|error| invalid(format!("Unable to get root as footer: {error:?}")))?;
        Ok((footer, footer_length))
    }

    fn check_rows(self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() != self.rows as usize || batch.column(0).null_count() != 0 {
            return Err(invalid("History range does not account for every row"));
        }
        let iids = binary(batch, 0)?;
        if iids.value(0) != self.first.0 || iids.value(self.rows as usize - 1) != self.last.0
            || (1..self.rows as usize).any(|row| iids.value(row - 1) > iids.value(row)) {
            return Err(invalid("History range has inconsistent IID fences"));
        }
        Ok(())
    }
}

fn footer_schema<'a>(footer: arrow_ipc::Footer<'a>) -> Result<arrow_ipc::Schema<'a>> {
    let stored = footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?;
    if !stored.endianness().equals_to_target_endianness() {
        return Err(invalid("the endianness of the source system does not match the endianness of the target system."));
    }
    Ok(stored)
}

fn batch_block<'a>(footer: arrow_ipc::Footer<'a>) -> Result<&'a arrow_ipc::Block> {
    let blocks = footer.recordBatches().ok_or_else(|| invalid("Unable to get record batches from IPC Footer"))?;
    if blocks.len() != 1 { return Err(wrong_layout()); }
    Ok(blocks.get(0))
}

fn load_decoder(footer: arrow_ipc::Footer<'_>, schema: SchemaRef, bytes: &Buffer) -> Result<FileDecoder> {
    let mut decoder = FileDecoder::new(schema, footer.version());
    if let Some(dictionaries) = footer.dictionaries() {
        for block in dictionaries {
            decoder.read_dictionary(block, &block_slice(bytes, block)?).map_err(invalid)?;
        }
    }
    Ok(decoder)
}

fn decode_batch(decoder: &FileDecoder, block: &arrow_ipc::Block, bytes: &Buffer) -> Result<RecordBatch> {
    decoder.read_record_batch(block, bytes).map_err(invalid)?.ok_or_else(|| invalid("History range has no batch"))
}

fn block_slice(bytes: &Buffer, block: &arrow_ipc::Block) -> Result<Buffer> {
    let (metadata, body) = file_block(block, 0..bytes.len() as u64).map_err(invalid)?.within(bytes.len())
        .ok_or_else(|| invalid("Arrow block exceeds its file"))?;
    let (start, length) = (metadata.start, body.end - metadata.start);
    if length < 4 || (length < 8 && bytes.get(start..start + 4) == Some(&[0xff; 4][..])) {
        return Err(invalid("Arrow block has a truncated prefix"));
    }
    Ok(bytes.slice_with_length(start, length))
}

fn forward_projection_bytes(block: &arrow_ipc::Block, bytes: &[u8], columns: usize, rows: usize,
    projection: &[usize]) -> Result<Option<usize>> {
    let metadata = usize::try_from(block.metaDataLength()).map_err(invalid)?;
    let prefix = if bytes.starts_with(&[0xff; 4]) { 8 } else { 4 };
    let header = bytes.get(prefix..metadata).ok_or_else(wrong_layout)?;
    let message = arrow_ipc::root_as_message(header).map_err(invalid)?;
    let Some(batch) = message.header_as_record_batch().filter(|batch| batch.compression().is_none()) else {
        return Ok(None);
    };
    if batch.length() != rows as i64 { return Err(invalid("History range does not account for every row")); }
    let body = bytes.get(metadata..).ok_or_else(wrong_layout)?;
    let buffer_count = columns.checked_mul(2).ok_or_else(wrong_layout)?;
    let nodes = batch.nodes().filter(|nodes| nodes.len() == columns).ok_or_else(wrong_layout)?;
    let buffers = batch.buffers().filter(|buffers| buffers.len() == buffer_count).ok_or_else(wrong_layout)?;
    if message.bodyLength() != body.len() as i64 || batch.variadicBufferCounts().is_some_and(|counts| !counts.is_empty()) {
        return Err(wrong_layout());
    }

    let mut selected = 0;
    for (column, node) in nodes.iter().enumerate() {
        let validity = forward_buffer(body, buffers.get(2 * column))?;
        let values = forward_buffer(body, buffers.get(2 * column + 1))?;
        let width = match column { 0 => 16, 1 => EventOrigin::WIDTH, _ => REVISION_WIDTH } as usize;
        let nulls = usize::try_from(node.null_count()).map_err(invalid)?;
        if node.length() != rows as i64 || values.len() < rows * width || nulls > rows
            || (nulls != 0 && (validity.len() < rows.div_ceil(8)
                || UnalignedBitChunk::new(validity, 0, rows).count_ones() != rows - nulls)) {
            return Err(wrong_layout());
        }
        if projection.contains(&column) { selected += validity.len() + values.len(); }
    }
    Ok(Some(selected))
}

fn forward_buffer<'a>(body: &'a [u8], buffer: &arrow_ipc::Buffer) -> Result<&'a [u8]> {
    let offset = usize::try_from(buffer.offset()).map_err(invalid)?;
    let length = usize::try_from(buffer.length()).map_err(invalid)?;
    field::span(offset, length, body.len()).ok().and_then(|span| body.get(span)).ok_or_else(wrong_layout)
}

fn forward_schema(columns: usize) -> SchemaRef {
    Arc::new(Schema::new(forward_fields(columns).collect::<Vec<_>>()))
}

fn forward_fields(columns: usize) -> impl Iterator<Item = Field> {
    [
        Field::new("iid", DataType::FixedSizeBinary(16), false),
        Field::new("origin", DataType::FixedSizeBinary(EventOrigin::WIDTH), true),
    ].into_iter().chain((0..columns).map(|index| Field::new(format!("revision_{index}"), DataType::FixedSizeBinary(REVISION_WIDTH), true)))
}

fn binary(batch: &RecordBatch, column: usize) -> Result<&FixedSizeBinaryArray> {
    batch.column(column).as_any().downcast_ref::<FixedSizeBinaryArray>().ok_or_else(wrong_layout)
}

pub struct ForwardPage {
    batch: RecordBatch,
    _charge: Arc<MemoryReservation>,
}

impl ForwardPage {
    pub fn revision(&self, row: usize, iid: Iid, origin: EventOrigin) -> Result<Option<[u8; 32]>> {
        if row >= self.batch.num_rows() || binary(&self.batch, 0)?.value(row) != iid.0
            || binary(&self.batch, 1)?.is_null(row)
            || binary(&self.batch, 1)?.value(row) != origin.0 {
            return Err(unidentified_event());
        }
        let values = binary(&self.batch, 2)?;
        values.is_valid(row).then(|| values.value(row).try_into().map_err(|_| wrong_layout())).transpose()
    }
}

fn wrong_layout() -> Anomaly { invalid("History range has the wrong Arrow layout") }

fn unidentified_event() -> Anomaly { invalid("Forward witness does not identify the resolved event") }

pub struct HistoryPage {
    batch: RecordBatch,
    iids: FixedSizeBinaryArray,
    origins: FixedSizeBinaryArray,
    keys: arrow_array::BinaryArray,
    positions: FixedSizeBinaryArray,
}

impl HistoryPage {
    #[allow(clippy::expect_used, reason = "`HistoryRange::read` compares the schema, which fixes an IID at 16 bytes.")]
    fn iid(&self, row: usize) -> Iid { Iid(self.iids.value(row).try_into().expect("history IID width")) }

    pub fn rows<'a>(&'a self, keys: &'a BTreeSet<Iid>) -> impl Iterator<Item = usize> + 'a {
        let keys = keys.range(self.iid(0)..=self.iid(self.batch.num_rows() - 1));
        keys.flat_map(move |key| {
            let first = cut::partition_places(0, self.batch.num_rows(), |row| self.iid(row) < *key);
            (first..self.batch.num_rows()).take_while(move |&row| self.iid(row) == *key)
        })
    }

    /// The event's complete entity key, recorded where its table keeps one.
    pub fn entity_key(&self, row: usize) -> Option<&[u8]> {
        self.keys.is_valid(row).then(|| self.keys.value(row))
    }

    pub fn event(&self, row: usize) -> Result<(EventHeader, Option<EventOrigin>)> {
        let time = |column: usize| Timestamp(self.batch.column(column).as_primitive::<Int64Type>().value(row));
        let origin = self.origins.is_valid(row).then(|| self.origins.value(row).try_into().map(EventOrigin)).transpose()
            .map_err(|_| wrong_layout())?;
        let op = match self.batch.column(4).as_primitive::<UInt8Type>().value(row) {
            0 => EventOp::Put, 1 => EventOp::Delete, 2 => EventOp::Erase, 3 => EventOp::Redacted,
            _ => return Err(invalid("Entity history contains an unknown operation")),
        };
        let position = self.positions.is_valid(row).then(|| self.positions.value(row).try_into().map(EventPosition::from_bytes))
            .transpose().map_err(|_| wrong_layout())?;
        Ok((EventHeader { position, iid: self.iid(row), system_from: time(1), valid_time: Interval::new(time(2), time(3))?,
            commit_position: self.batch.column(5).as_primitive::<UInt32Type>().value(row), op }, origin))
    }
}

pub fn ranges(bytes: &[u8], root: HistoryRoot, owner: [u8; 32], keys: Option<&BTreeSet<Iid>>) -> Result<Vec<HistoryRange>> {
    ranges_matching(bytes, root, owner, |first, last| keys.is_none_or(|keys| keys.range(first..=last).next().is_some()))
}

pub fn ranges_matching(bytes: &[u8], root: HistoryRoot, owner: [u8; 32], keep: impl Fn(Iid, Iid) -> bool) -> Result<Vec<HistoryRange>> {
    verify(bytes, root.length, root.digest)?;
    let miscounted = || invalid("Entity history directory has an invalid entry count");
    let mut rest = bytes;
    if field::array(&mut rest) != Some(*ROOT_MAGIC) || field::array(&mut rest) != Some(owner) {
        return Err(invalid("Entity history directory belongs to another primary trie"));
    }
    let count = field::u32_le(&mut rest).ok_or_else(miscounted)? as usize;
    if Some(rest.len()) != count.checked_mul(ENTRY_BYTES) { return Err(miscounted()); }
    let mut tiling = Tiling::new();
    let mut result = Vec::new();
    for _ in 0..count {
        let entry = HistoryRange::take(&mut rest).ok_or_else(miscounted)?;
        if entry.first > entry.last || entry.rows as usize > ROWS_PER_RANGE || entry.length as usize > MAX_RANGE_BYTES {
            return Err(misplaced());
        }
        tiling.accept(&entry.span(), root.offset).map_err(untiled)?;
        if keep(entry.first, entry.last) { result.push(entry); }
    }
    if !tiling.reaches(root.offset) { return Err(invalid("Entity history directory omits object ranges")); }
    Ok(result)
}

pub struct HistoryWriter<W> {
    sink: W,
    offset: u64,
    directory: Vec<u8>,
    /// The ranges in the directory, held to the rule that its readers hold them to.
    tiling: Tiling,
    charge: Arc<MemoryReservation>,
    failed_range: bool,
}

struct RangeSink<'a, W> {
    sink: &'a mut W,
    length: usize,
    digest: Sha256,
    exceeded: bool,
}

impl<W: Write> Write for RangeSink<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_RANGE_BYTES - self.length {
            self.exceeded = true;
            return Err(io::Error::other("History exceeds its page or directory allowance"));
        }
        let written = self.sink.write(bytes)?;
        self.digest.update(bytes.get(..written).ok_or_else(|| io::Error::other("History output took more bytes than it was given"))?);
        self.length += written;
        Ok(written)
    }

    // The outer history writer flushes the sink after it writes the directory.
    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

impl<W: Write> HistoryWriter<W> {
    pub fn new(sink: W, owner: [u8; 32], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let charge = memory.reserve(4096)?;
        let mut directory = Vec::with_capacity(charge.bytes());
        directory.extend(ROOT_MAGIC);
        directory.extend(owner);
        directory.extend([0; 4]);
        Ok(Self { sink, offset: 0, directory, tiling: Tiling::new(), charge, failed_range: false })
    }

    pub fn append(&mut self, page: u32, events: &EventBatch) -> Result<()> {
        for first in (0..events.len()).step_by(ROWS_PER_RANGE) {
            let end = (first + ROWS_PER_RANGE).min(events.len());
            let len = end - first;
            let credit = Credit::with_chunk(self.charge.budget(), 0);
            let mut iids = FundedFixedSizeBinaryBuilder::with_capacity(&credit, len, 16)?;
            let mut system_from = FundedInt64Builder::with_capacity(&credit, len)?;
            let mut valid_from = FundedInt64Builder::with_capacity(&credit, len)?;
            let mut valid_to = FundedInt64Builder::with_capacity(&credit, len)?;
            let mut ops = FundedUInt8Builder::with_capacity(&credit, len)?;
            let mut commit_positions = FundedUInt32Builder::with_capacity(&credit, len)?;
            let mut origins = FundedFixedSizeBinaryBuilder::with_capacity(&credit, len, EventOrigin::WIDTH)?;
            let mut keys = FundedBinaryBuilder::with_capacity(&credit, len, 0)?;
            let mut positions = FundedFixedSizeBinaryBuilder::with_capacity(&credit, len, EventPosition::WIDTH)?;
            let mut low = None;
            let mut high = None;
            for row in first..end {
                let header = events.header(row)?;
                if high.is_some_and(|previous| previous > header.iid) {
                    return Err(invalid("Primary page must be sorted by IID"));
                }
                if low.is_none() { low = Some(header.iid); }
                high = Some(header.iid);
                iids.append_value(&header.iid.0)?;
                system_from.append_value(header.system_from.0)?;
                valid_from.append_value(header.valid_time.lower().0)?;
                valid_to.append_value(header.valid_time.upper().0)?;
                ops.append_value(match header.op {
                    EventOp::Put => 0, EventOp::Delete => 1, EventOp::Erase => 2, EventOp::Redacted => 3,
                })?;
                commit_positions.append_value(header.commit_position)?;
                match events.origin(row)? {
                    Some(origin) => origins.append_value(&origin.0)?,
                    None => origins.append_null()?,
                }
                keys.append_option(events.entity_key(row)?)?;
                match header.position {
                    Some(position) => positions.append_value(&position.to_bytes())?,
                    None => positions.append_null()?,
                }
            }
            let columns = vec![
                Arc::clone(iids.finish()?.array()),
                Arc::clone(system_from.finish()?.array()),
                Arc::clone(valid_from.finish()?.array()),
                Arc::clone(valid_to.finish()?.array()),
                Arc::clone(ops.finish()?.array()),
                Arc::clone(commit_positions.finish()?.array()),
                Arc::clone(origins.finish()?.array()),
                Arc::clone(keys.finish()?.array()),
                Arc::clone(positions.finish()?.array()),
            ];
            let batch = RecordBatch::try_new(Arc::clone(schema()), columns).map_err(invalid)?;
            let encode_bound = batch.get_array_memory_size().checked_add(4096)
                .ok_or_else(|| invalid("Entity history page size overflow"))?;
            let _encode = self.charge.budget().reserve(encode_bound)?;
            let (Some(low), Some(high)) = (low, high) else { return Err(invalid("History range has no rows")) };
            self.write_range(page, first, low, high, &batch)?;
        }
        Ok(())
    }

    pub fn append_forward_revisions(&mut self, page: u32, events: &EventBatch, columns: usize,
        mut revision: impl FnMut(usize, &crate::event::EventRef<'_>, usize) -> Result<Option<[u8; 32]>>) -> Result<()> {
        let schema = forward_schema(columns);
        for first in (0..events.len()).step_by(ROWS_PER_RANGE) {
            let end = (first + ROWS_PER_RANGE).min(events.len());
            let len = end - first;
            let plain_iids = match events.iids() {
                Ok(rtdb_columnar::IidView::Plain(values)) => Some(values),
                _ => None,
            };
            let origins = events.origins().ok().flatten().filter(|origins| (first..end).all(|row| {
                origins.is_valid(row) || origins.value(row).iter().all(|&byte| byte == 0)
            }));
            let credit = Credit::new(self.charge.budget());
            let mut iids = plain_iids.is_none()
                .then(|| FundedFixedSizeBinaryBuilder::with_capacity(&credit, len, 16)).transpose()?;
            let mut origin = origins.is_none()
                .then(|| FundedFixedSizeBinaryBuilder::with_capacity(&credit, len, EventOrigin::WIDTH)).transpose()?;
            let mut revisions = try_funded_vec_with_capacity(columns, credit.allocator())?;
            for _ in 0..columns {
                revisions.push(FundedFixedSizeBinaryBuilder::with_capacity(&credit, len, REVISION_WIDTH)?);
            }
            let mut low = None;
            let mut high = None;
            for row in first..end {
                let event = events.borrow_event(row)?;
                let iid = event.header().iid;
                if high.is_some_and(|previous| previous > iid) { return Err(invalid("Primary page must be sorted by IID")); }
                low.get_or_insert(iid);
                high = Some(iid);
                if let Some(iids) = &mut iids { iids.append_value(&iid.0)?; }
                if let Some(origin) = &mut origin {
                    if let Some(value) = event.origin() { origin.append_value(&value.0)?; }
                    else { origin.append_null()?; }
                }
                for (column, values) in revisions.iter_mut().enumerate() {
                    if let Some(value) = revision(row, &event, column)? {
                        values.append_value(&value)?;
                    } else { values.append_null()?; }
                }
            }
            let iids: arrow_array::ArrayRef = match (iids, plain_iids) {
                (Some(iids), _) => Arc::clone(iids.finish()?.array()),
                (None, Some(plain)) => Arc::new(plain.slice(first, len)),
                (None, None) => return Err(invalid("Primary page has no IIDs")),
            };
            let origins: arrow_array::ArrayRef = match (origin, origins) {
                (Some(origin), _) => Arc::clone(origin.finish()?.array()),
                (None, None) => return Err(invalid("Primary page has no event origins")),
                (None, Some(origins)) => {
                    let slice = origins.slice(first, len);
                    if slice.null_count() == 0 { Arc::new(slice) } else {
                        let mut valid = FundedNullBufferBuilder::with_capacity(&credit, len)?;
                        for row in 0..len { valid.append(slice.is_valid(row))?; }
                        Arc::new(FixedSizeBinaryArray::try_new(
                            EventOrigin::WIDTH, slice.values().clone(), valid.finish_null_buffer().0,
                        ).map_err(invalid)?)
                    }
                }
            };
            let mut arrays = Vec::with_capacity(columns + 2);
            arrays.extend([iids, origins]);
            for values in revisions {
                arrays.push(Arc::clone(values.finish()?.array()));
            }
            let batch = RecordBatch::try_new(Arc::clone(&schema), arrays).map_err(invalid)?;
            let bound = batch.columns().iter().try_fold(rtdb_columnar::ipc::schema_translation_bound(&schema)?, |bytes, array| {
                array.to_data().get_slice_memory_size().map_err(invalid)?.checked_mul(4)
                    .and_then(|body| bytes.checked_add(body)).ok_or_else(|| invalid("History range size exceeds memory"))
            })?;
            let _encode = self.charge.budget().reserve(bound)?;
            let (Some(low), Some(high)) = (low, high) else { return Err(invalid("History range has no rows")) };
            self.write_range(page, first, low, high, &batch)?;
        }
        Ok(())
    }

    fn write_range(&mut self, page: u32, first: usize, low: Iid, high: Iid, batch: &RecordBatch) -> Result<()> {
        if self.failed_range { return Err(invalid("History contains an incomplete range")); }
        self.failed_range = true;
        let directory_end = self.directory.len() + ENTRY_BYTES;
        if directory_end > MAX_ROOT_BYTES {
            return Err(invalid("History exceeds its page or directory allowance"));
        }
        let first = u32::try_from(first).map_err(invalid)?;
        self.offset.checked_add(MAX_RANGE_BYTES as u64).ok_or_else(|| invalid("History range offset overflow"))?;
        let lease = sole_grant(&mut self.charge)?;
        if directory_end > lease.bytes() {
            lease.grow_to((lease.bytes() * 2).min(MAX_ROOT_BYTES))?;
        }
        if directory_end > self.directory.capacity() {
            self.directory.try_reserve_exact(lease.bytes() - self.directory.len()).map_err(invalid)?;
        }
        let mut sink = RangeSink { sink: &mut self.sink, length: 0, digest: Sha256::new(), exceeded: false };
        let written = (|| {
            let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut sink, batch.schema_ref())?;
            writer.write(batch)?;
            writer.finish()
        })();
        if sink.exceeded { return Err(invalid("History exceeds its page or directory allowance")); }
        written.map_err(invalid)?;
        let length = sink.length as u32;
        let digest = sink.digest.finalize();
        let rows = u32::try_from(batch.num_rows()).map_err(invalid)?;
        self.tiling.accept(&Span { page, first_row: first, rows, offset: self.offset, length }, u64::MAX).map_err(untiled)?;
        self.directory.extend(low.0);
        self.directory.extend(high.0);
        self.directory.extend(page.to_le_bytes());
        self.directory.extend(first.to_le_bytes());
        self.directory.extend(rows.to_le_bytes());
        self.directory.extend(self.offset.to_le_bytes());
        self.directory.extend(length.to_le_bytes());
        self.directory.extend(digest);
        self.offset += u64::from(length);
        self.failed_range = false;
        Ok(())
    }

    pub fn finish(mut self) -> Result<(W, HistoryRoot)> {
        if self.failed_range { return Err(invalid("History contains an incomplete range")); }
        let count = ((self.directory.len() - 44) / ENTRY_BYTES) as u32;
        self.directory.get_mut(40..44).ok_or_else(|| invalid("Entity history directory has no header"))?
            .copy_from_slice(&count.to_le_bytes());
        let root = HistoryRoot { offset: self.offset, length: self.directory.len() as u32, digest: Sha256::digest(&self.directory).into() };
        self.sink.write_all(&self.directory).map_err(invalid)?;
        self.sink.flush().map_err(invalid)?;
        Ok((self.sink, root))
    }
}

fn verify(bytes: &[u8], length: u32, digest: [u8; 32]) -> Result<()> {
    if bytes.len() != length as usize || <[u8; 32]>::from(Sha256::digest(bytes)) != digest {
        return Err(invalid("Entity history range failed authentication"));
    }
    Ok(())
}

fn untiled(fault: Fault) -> Anomaly {
    match fault {
        Fault::Misplaced => misplaced(),
        Fault::Rows => invalid("Entity history row offset overflow"),
        Fault::PastEnd => invalid("Entity history range extends beyond its directory"),
    }
}

fn misplaced() -> Anomaly { invalid("Entity history directory has an invalid page range") }
fn invalid(error: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::ENTITY_HISTORY, error.to_string()) }

#[test]
fn history_range_reuses_authenticated_arrow_buffers() {
    let iid = Iid([3; 16]);
    let event = crate::event::StoredEvent {
        admission: None,
        position: None, origin: None, commit_position: 0, entity_key: None, recency: None,
        iid, system_from: Timestamp(4), valid_time: Interval::ALL,
        operation: crate::event::StoredOperation::DELETE,
    };
    let source = EventBatch::new(crate::batch::build_event_batch(&[event], None, None).unwrap()).unwrap();
    let owner = [42; 32];
    let mut writer = HistoryWriter::new(Vec::new(), owner, &MemoryBudget::new(1 << 20)).unwrap();
    writer.append(0, &source).unwrap();
    let (bytes, root) = writer.finish().unwrap();
    let encoded = Buffer::from_vec(bytes);
    let range = ranges(&encoded[root.offset as usize..], root, owner, None).unwrap()[0];
    let file = encoded.slice_with_length(range.offset as usize, range.length as usize);
    let reference_bytes = file.to_vec();
    let reference = arrow_ipc::reader::FileReader::try_new(std::io::Cursor::new(&reference_bytes), None)
        .unwrap().next().unwrap().unwrap();
    let inside = file.as_ptr() as usize..file.as_ptr() as usize + file.len();

    let decoded = range.read(file).unwrap();
    drop(encoded);
    assert!(inside.contains(&(decoded.iids.value(0).as_ptr() as usize)));
    assert_eq!(decoded.0, reference);
    let mut writer = arrow_ipc::writer::FileWriter::try_new(Vec::new(), decoded.0.schema_ref()).unwrap();
    writer.write(&decoded.0).unwrap();
    assert_eq!(writer.into_inner().unwrap(), reference_bytes);
}


#[test]
fn forward_ranges_preserve_bytes_for_plain_and_run_end_iids() {
    let iid = Iid([3; 16]);
    let mut events = vec![crate::event::StoredEvent {
        admission: None,
        position: None, origin: Some(EventOrigin([7; EventOrigin::WIDTH as usize])),
        commit_position: 0, entity_key: None, recency: None, iid, system_from: Timestamp(4),
        valid_time: Interval::ALL, operation: crate::event::StoredOperation::DELETE,
    }; 2];
    events[1].origin = None;
    let memory = MemoryBudget::new(1 << 20);
    let encode = |encoding| {
        let events = EventBatch::new(crate::batch::build_event_batch(&events, None, encoding).unwrap()).unwrap();
        let mut writer = HistoryWriter::new(Vec::new(), [42; 32], &memory).unwrap();
        writer.append_forward_revisions(0, &events, 1, |row, _, _| Ok((row == 0).then_some([5; 32]))).unwrap();
        writer.finish().unwrap().0
    };
    assert_eq!(encode(None), encode(Some(rtdb_value::logical::RunEndWidth::I16)));
}

#[test]
fn a_partially_written_history_range_cannot_be_finalized() {
    struct BrokenSink(usize);
    impl Write for BrokenSink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.0 == 0 { return Err(io::Error::other("sink failed")); }
            let written = bytes.len().min(self.0);
            self.0 -= written;
            Ok(written)
        }

        fn flush(&mut self) -> io::Result<()> { Ok(()) }
    }

    let batch = RecordBatch::new_empty(Arc::clone(schema()));
    let mut writer = HistoryWriter::new(BrokenSink(12), [42; 32], &MemoryBudget::new(1 << 20)).unwrap();
    let iid = Iid([3; 16]);
    assert!(writer.write_range(0, 0, iid, iid, &batch).is_err());
    assert!(writer.finish().is_err());
}

#[test]
fn a_history_that_leaves_out_a_page_is_not_written() {
    let event = crate::event::StoredEvent {
        admission: None, position: None, origin: None, commit_position: 0, entity_key: None, recency: None,
        iid: Iid([3; 16]), system_from: Timestamp(4), valid_time: Interval::ALL,
        operation: crate::event::StoredOperation::DELETE,
    };
    let events = EventBatch::new(crate::batch::build_event_batch(&[event], None, None).unwrap()).unwrap();
    let mut writer = HistoryWriter::new(Vec::new(), [42; 32], &MemoryBudget::new(1 << 20)).unwrap();
    writer.append(0, &events).unwrap();
    assert!(writer.append(2, &events).is_err());
    assert!(writer.finish().is_err());
}

#[test]
fn history_writer_append_charges_funded_columns_and_releases_on_drop() {
    let iid = Iid([5; 16]);
    let events = vec![crate::event::StoredEvent {
        admission: None,
        position: None,
        origin: Some(EventOrigin([9; EventOrigin::WIDTH as usize])),
        commit_position: 2,
        entity_key: Some(Arc::from(b"entity-key".as_slice())),
        recency: None,
        iid,
        system_from: Timestamp(10),
        valid_time: Interval::ALL,
        operation: crate::event::StoredOperation::DELETE,
    }];
    let batch = EventBatch::new(crate::batch::build_event_batch(&events, None, None).unwrap()).unwrap();
    let memory = MemoryBudget::new(1 << 20);
    let mut writer = HistoryWriter::new(Vec::new(), [11; 32], &memory).unwrap();
    writer.append(0, &batch).unwrap();
    let (bytes, root) = writer.finish().unwrap();
    assert!(!bytes.is_empty());
    assert!(root.length > 0);
    assert_eq!(memory.used_bytes(), 0);
}
