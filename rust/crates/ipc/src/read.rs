//! Arrow IPC stream and schema message readers.

use std::borrow::Cow;
use std::io::{Cursor, Read};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{Buffer, MutableBuffer};
use arrow_schema::{DataType, Schema, SchemaRef};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    FundedAllocation, FundedBatch,
    ipc::message_place::{MessageFault, lead, may_decode_to, metadata_place, next_room},
};
use rtdb_value::error::{Anomaly, Result};

use super::{
    admission::{
        StreamAdmission, StreamFrame, allocation_add, compressed_buffer_length, decoded_buffer_span, stream_message,
        validate_lz4_batch, visit_stream_frames,
    },
    allocation::BLOCK_ALIGNMENT, column_projection::ColumnProjection, decoded_schema, funded::sole_grant, invalid, nulls,
    read_error,
    read_step::{self, StreamBodyAction, StreamSourceKind},
    within,
};

enum StreamInput<R> {
    Reader(R),
    Retained { bytes: Bytes, position: usize },
}

impl<R: Read> StreamInput<R> {
    fn next_message(&mut self, alignment: usize) -> Result<Option<(Cow<'_, [u8]>, Buffer)>> {
        match self {
            Self::Reader(reader) => {
                let Some((metadata, length)) = read_message_header(reader)? else { return Ok(None); };
                Ok(Some((Cow::Owned(metadata), read_message_body(reader, length)?)))
            }
            Self::Retained { bytes, position } => {
                if *position == bytes.len() { return Ok(None); }
                let Some(StreamFrame { header, body, .. }) = stream_message(bytes, position)? else { return Ok(None); };
                let body = slice_retained_stream_body(bytes, body, alignment);
                Ok(Some((Cow::Borrowed(header), body)))
            }
        }
    }
}

#[allow(clippy::disallowed_types, reason = "Arrow's reader takes its dictionaries in this type, which it looks up by id")]
pub struct ArrowStream<R = Cursor<Arc<[u8]>>> {
    input: StreamInput<R>,
    schema: SchemaRef,
    projected: SchemaRef,
    projection: Option<ColumnProjection>,
    dictionaries: std::collections::HashMap<i64, ArrayRef>,
    body_alignment: usize,
    finished: bool,
}

impl ArrowStream<Cursor<Arc<[u8]>>> {
    pub fn open(bytes: Arc<[u8]>, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::from_reader(Cursor::new(bytes), projection)
    }
    /// Decodes one batch at a time from admitted IPC bytes that own their allocation charge.
    /// Decoded buffers may retain the input bytes after the iterator is dropped.
    /// The caller retains the decoder reservation as in [`Self::from_reader`].
    pub fn from_bytes(bytes: Bytes, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::from_input(StreamInput::Retained { bytes, position: 0 }, projection)
    }
}
impl<R: Read> ArrowStream<R> {
    /// The caller reserves schema, dictionaries and the largest decoded message before opening the reader.
    /// Returned buffers and schemas may outlive the reader; retain their reservation until they are released.
    pub fn from_reader(reader: R, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::from_input(StreamInput::Reader(reader), projection)
    }
    fn from_input(mut input: StreamInput<R>, projection: Option<Vec<usize>>) -> Result<Self> {
        let schema = {
            let (metadata, body) = input.next_message(std::mem::align_of::<u128>())?.ok_or_else(|| invalid("Arrow stream has no schema"))?;
            if !body.is_empty() { return Err(invalid("Arrow schema has a body")); }
            decoded_schema::adapt(&Arc::new(read_schema_header(&metadata)?))?
        };
        let (projected, projection) = ColumnProjection::prepare(&schema, projection)?;
        let body_alignment = stream_body_alignment(&schema);
        Ok(Self { input, schema, projected, projection, dictionaries: Default::default(), body_alignment, finished: false })
    }
    pub fn schema(&self) -> SchemaRef { Arc::clone(&self.projected) }
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        while let Some((metadata, body)) = self.input.next_message(self.body_alignment)? {
            check_stated_buffers(&metadata, &body)?;
            let input_columns = self.projection.as_ref().map(|projection| projection.input_columns.as_slice());
            if let Some(batch) = decode_stream_batch(metadata, align_ipc_body(body), &self.schema, &mut self.dictionaries, input_columns)? {
                return ColumnProjection::restore(self.projection.as_ref(), batch, &self.projected).map(Some);
            }
        }
        Ok(None)
    }
}
impl<R: Read> Iterator for ArrowStream<R> {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.finished { return None; }
        match self.next_batch() { Ok(Some(batch)) => Some(Ok(batch)), Ok(None) => { self.finished = true; None }, Err(error) => { self.finished = true; Some(Err(error)) } }
    }
}

/// The alignment at which every buffer of a stream body with this schema decodes in place, given the eight-byte
/// buffer offsets writers keep.
fn stream_body_alignment(schema: &Schema) -> usize {
    read_step::stream_alignment_for(schema.fields().iter().any(|field| wide(field.data_type())))
}

fn wide(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal128(..) | DataType::Decimal256(..) | DataType::Utf8View | DataType::BinaryView => true,
        DataType::Dictionary(_, values) => wide(values),
        DataType::List(child) | DataType::LargeList(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _)
        | DataType::ListView(child) | DataType::LargeListView(child) => wide(child.data_type()),
        _ => wide_composite(data_type),
    }
}

fn wide_composite(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(fields) => fields.iter().any(|field| wide(field.data_type())),
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| wide(field.data_type())),
        DataType::RunEndEncoded(ends, values) => wide(ends.data_type()) || wide(values.data_type()),
        _ => false,
    }
}

fn slice_retained_stream_body(bytes: &Bytes, body: Range<usize>, alignment: usize) -> Buffer {
    if body.is_empty() { return Buffer::default(); }
    let body = bytes.slice(body);
    // Arrow's per-array alignment copies can change the batch's later memory charge.
    match read_step::stream_body_copy_action(false, body.as_ptr().align_offset(alignment)) {
        StreamBodyAction::Empty => Buffer::default(),
        StreamBodyAction::BorrowAligned => Buffer::from(body),
        StreamBodyAction::CopyUnaligned => Buffer::from(body.to_vec()),
    }
}

pub use rtdb_columnar::ipc::framing::{MessagePrefix, read_message_prefix};

/// What is wrong with the place of a message, where `outside` says which part passes the end of its bytes.
pub fn message_fault(fault: MessageFault, outside: &'static str) -> Anomaly {
    invalid(match fault {
        MessageFault::Prefix => "Arrow IPC prefix is truncated",
        MessageFault::Negative => "Arrow message states a negative length",
        MessageFault::Overflow => "Arrow allocation exceeds addressable memory",
        MessageFault::Outside => outside,
    })
}

fn read_message_header(reader: &mut (impl Read + ?Sized)) -> Result<Option<(Vec<u8>, usize)>> {
    let Some(prefix) = read_message_prefix(reader).map_err(invalid)? else { return Ok(None); };
    let length = prefix.metadata_length;
    if length == 0 { return Ok(None); }
    let metadata = read_stated(reader, usize::try_from(length).map_err(invalid)?)?;
    let message = rtdb_arrow_ipc::root_as_message(&metadata).map_err(invalid)?;
    let length = usize::try_from(message.bodyLength()).map_err(invalid)?;
    Ok(Some((metadata, length)))
}

/// The next bytes of a stream that states `length` of them. The caller may not have looked at the stream before, so the
/// memory follows what arrives and not what is stated.
fn read_stated(reader: &mut (impl Read + ?Sized), length: usize) -> Result<Vec<u8>> {
    const FIRST_ROOM: usize = 64 * 1024;
    let mut bytes = Vec::new();
    while bytes.len() < length {
        let held = bytes.len();
        let room = next_room(held, length, FIRST_ROOM);
        bytes.reserve_exact(room);
        bytes.resize(held + room, 0);
        reader.read_exact(bytes.get_mut(held..).unwrap_or_default()).map_err(read_error)?;
    }
    Ok(bytes)
}

/// Each buffer that a record or a dictionary states lies inside the body that came with it, and a compressed one states no
/// more bytes than its own can give. LZ4 is measured by decoding it (`validate_lz4_batch`).
fn check_stated_buffers(metadata: &[u8], body: &[u8]) -> Result<()> {
    let message = rtdb_arrow_ipc::root_as_message(metadata).map_err(invalid)?;
    let Some(batch) = stream_batch_header(&message) else { return Ok(()); };
    let compression = batch.compression();
    let zstd = compression.is_some_and(|compression| compression.codec() == rtdb_arrow_ipc::CompressionType::ZSTD);
    for buffer in batch.buffers().into_iter().flatten() {
        let (span, decoded, decompresses) =
            decoded_buffer_span(buffer, body.len(), compression.is_some(), |start| compressed_buffer_length(body, start))?;
        // The decoded length stands in the first eight bytes of the buffer.
        if !read_step::zstd_buffer_valid(zstd, decompresses, may_decode_to(span.len().saturating_sub(8), decoded)) {
            return Err(invalid("A compressed Arrow buffer states more bytes than it can hold"));
        }
    }
    Ok(())
}

fn read_message_body(reader: &mut (impl Read + ?Sized), length: usize) -> Result<Buffer> {
    let body = read_stated(reader, length)?;
    Ok(if body.is_empty() { Buffer::default() } else { Buffer::from(body) })
}

pub fn read_stream(bytes: Arc<[u8]>) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let reader = ArrowStream::open(bytes, None)?;
    let schema = reader.schema();
    Ok((schema, reader.collect::<Result<Vec<_>>>()?))
}

/// Applies IPC stream field nullability to an already decoded batch without copying its value buffers.
/// Returns a replacement only when the stream reader would change the schema.
pub fn adapt_stream_batch(batch: &RecordBatch) -> Result<Option<RecordBatch>> { decoded_schema::adapt_batch(batch) }

/// Owns a complete IPC stream's decoded schema and independently funded pages.
pub struct OwnedStream {
    pub(crate) schema: SchemaRef,
    pub(crate) pages: Vec<FundedBatch>,
    pub(crate) _schema_reservation: Arc<MemoryReservation>,
}

impl OwnedStream {
    /// The input must end with an IPC end marker. Its allocation belongs to the caller.
    pub fn read(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous(StreamSource::Borrowed(bytes), memory)
    }

    /// Requires a complete IPC stream whose input bytes own their allocation charge.
    pub fn read_bytes(bytes: Bytes, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous(StreamSource::Bytes(&bytes), memory)
    }

    /// The input must end with an IPC end marker.
    /// Decoded arrays can retain the input allocation, so carry its existing charge in the buffer owner.
    pub fn read_buffer(bytes: Buffer, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous(StreamSource::Buffer(&bytes), memory)
    }

    fn read_contiguous(source: StreamSource<'_>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut admission = StreamAdmission::new(memory);
        visit_stream_frames(source.bytes(), true, |frame| admission.push(source, frame))?;
        admission.decode(memory)
    }

    /// Reads a schema-less IPC stream (`[DictionaryBatch*][RecordBatch*][EOS]`) against a pre-resolved `schema`.
    /// The input must end with an IPC end marker. Its allocation belongs to the caller.
    pub fn read_with_schema(bytes: &[u8], schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous_with_schema(StreamSource::Borrowed(bytes), schema, memory)
    }

    /// Reads a schema-less IPC stream (`[DictionaryBatch*][RecordBatch*][EOS]`) against a pre-resolved `schema`.
    /// Decoded arrays can retain the input allocation, so carry its existing charge in the buffer owner.
    pub fn read_buffer_with_schema(bytes: Buffer, schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous_with_schema(StreamSource::Buffer(&bytes), schema, memory)
    }

    fn read_contiguous_with_schema(source: StreamSource<'_>, schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let schema = decoded_schema::adapt(&schema)?;
        let mut admission = StreamAdmission::new_with_schema(memory, &schema);
        visit_stream_frames(source.bytes(), true, |frame| {
            let kind = frame.message.header_type();
            if !read_step::schemaless_frame_allowed(
                kind == rtdb_arrow_ipc::MessageHeader::RecordBatch,
                kind == rtdb_arrow_ipc::MessageHeader::DictionaryBatch,
            ) {
                return Err(invalid("Schema-less Arrow stream requires RecordBatch or DictionaryBatch messages"));
            }
            admission.push(source, frame)
        })?;
        admission.decode_with_schema(schema, memory)
    }

    /// Reads a complete IPC stream with each message held in a separate funded buffer.
    pub fn read_frames(frames: &[Buffer], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let (end, frames) = frames.split_last().ok_or_else(|| invalid("Arrow stream has no end marker"))?;
        let end_bytes = end.as_slice();
        let at = |i: usize| end_bytes.get(i).copied().unwrap_or(0);
        if !read_step::is_stream_end_marker(end_bytes.len(), at(0), at(1), at(2), at(3), at(4), at(5), at(6), at(7)) {
            return Err(invalid("Arrow stream has no end marker"));
        }
        let mut admission = StreamAdmission::new(memory);
        for frame in frames {
            let mut position = 0;
            let parsed = stream_message(frame, &mut position)?
                .ok_or_else(|| invalid("Arrow stream ended before its last frame"))?;
            if position != frame.len() { return Err(invalid("Arrow stream frame contains trailing bytes")); }
            admission.push(StreamSource::Buffer(frame), parsed)?;
        }
        admission.decode(memory)
    }

    /// Borrow the schema under this stream's charge. Owned pages also carry the shared schema charge.
    pub fn schema(&self) -> &SchemaRef { &self.schema }
    pub fn pages(&self) -> &[FundedBatch] { &self.pages }
    pub fn into_pages(self) -> Vec<FundedBatch> { self.pages }
}

#[derive(Clone, Copy)]
pub enum StreamSource<'a> {
    Borrowed(&'a [u8]),
    Bytes(&'a Bytes),
    Buffer(&'a Buffer),
}

impl<'a> StreamSource<'a> {
    pub fn bytes(self) -> &'a [u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Bytes(bytes) => bytes.as_ref(),
            Self::Buffer(bytes) => bytes.as_slice(),
        }
    }

    pub fn needs_copy(self, bytes: &[u8], dense_unions: bool) -> bool {
        let kind = match self {
            Self::Borrowed(_) => StreamSourceKind::Borrowed,
            Self::Bytes(_) => StreamSourceKind::Bytes,
            Self::Buffer(_) => StreamSourceKind::Buffer,
        };
        read_step::stream_source_needs_copy(
            kind,
            bytes.is_empty(),
            dense_unions,
            bytes.as_ptr().align_offset(std::mem::align_of::<u128>()) == 0,
            bytes.as_ptr().align_offset(std::mem::align_of::<i32>()) == 0,
        )
    }

    pub fn body(
        self,
        range: Range<usize>,
        dense_unions: bool,
        grant: &mut MemoryReservation,
    ) -> Result<(Buffer, Option<Arc<FundedAllocation>>)> {
        if range.is_empty() { return Ok((Buffer::default(), None)); }
        let bytes = within(self.bytes(), range.clone())?;
        if self.needs_copy(bytes, dense_unions) {
            let mut backing = grant.split_off(allocation_add(bytes.len(), 256)?)?;
            let body = Buffer::from_slice_ref(bytes);
            sole_grant(&mut backing)?.settle_to(body.capacity())?;
            return Ok(rtdb_columnar::ipc::fund_ipc_body(&body, backing, None));
        }
        let raw = match self {
            Self::Bytes(bytes) => Buffer::from(bytes.slice(range)),
            Self::Buffer(bytes) => bytes.slice_with_length(range.start, range.len()),
            Self::Borrowed(_) => return Err(invalid("A borrowed Arrow body was not copied")),
        };
        let zero = grant.budget().reserve(0)?;
        Ok(rtdb_columnar::ipc::fund_ipc_body(&raw, zero, None))
    }
}

/// Ensures dense union offsets can be read before Arrow aligns the decoded arrays.
pub fn align_ipc_body(body: Buffer) -> Buffer {
    align_ipc_block(body, 0)
}

pub fn ipc_body_aligned(body: &[u8]) -> bool {
    body.as_ptr().align_offset(std::mem::align_of::<i32>()) == 0
}

/// `align_ipc_body` for the body starting `body_start` bytes into a whole IPC block.
pub fn align_ipc_block(block: Buffer, body_start: usize) -> Buffer {
    if block.get(body_start..).is_none_or(ipc_body_aligned) {
        return block;
    }
    let padding = lead(body_start, BLOCK_ALIGNMENT);
    let mut aligned = MutableBuffer::new(padding + block.len());
    aligned.extend_zeros(padding);
    aligned.extend_from_slice(block.as_slice());
    Buffer::from(aligned).slice(padding)
}

#[allow(clippy::disallowed_types, reason = "Arrow's reader takes its dictionaries in this type, which it looks up by id")]
pub fn decode_stream_batch(
    mut metadata: Cow<'_, [u8]>, body: Buffer, schema: &SchemaRef,
    dictionaries: &mut std::collections::HashMap<i64, ArrayRef>, projection: Option<&[usize]>,
) -> Result<Option<RecordBatch>> {
    let message = rtdb_arrow_ipc::root_as_message(&metadata).map_err(invalid)?;
    let message = if stream_batch_needs_normalization(&message, &body)? {
        nulls::normalize(metadata.to_mut(), &body, schema)?;
        rtdb_arrow_ipc::root_as_message(&metadata).map_err(invalid)?
    } else {
        message
    };
    if let Some(batch) = message.header_as_record_batch() {
        return rtdb_arrow_ipc::reader::read_record_batch(&body, batch, Arc::clone(schema), dictionaries, projection, &message.version()).map(Some).map_err(invalid);
    }
    let dictionary = message.header_as_dictionary_batch().ok_or_else(|| invalid("Unexpected Arrow stream message"))?;
    rtdb_arrow_ipc::reader::read_dictionary(&body, dictionary, schema, dictionaries, &message.version()).map_err(invalid)?;
    Ok(None)
}

pub fn stream_batch_header<'a>(message: &rtdb_arrow_ipc::Message<'a>) -> Option<rtdb_arrow_ipc::RecordBatch<'a>> {
    message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch().and_then(|dictionary| dictionary.data()))
}

pub fn stream_batch_needs_normalization(message: &rtdb_arrow_ipc::Message<'_>, body: &[u8]) -> Result<bool> {
    let Some(batch) = stream_batch_header(message) else { return Ok(false); };
    validate_lz4_batch(batch, body)?;
    let nodes = batch.nodes().ok_or_else(|| invalid("Arrow batch has no field nodes"))?;
    Ok(nodes.iter().any(|node| node.null_count() < 0))
}

/// Repairs legacy null counts in a record or dictionary message header.
/// The caller preflights the frame and reserves the header copy and codec workspace.
pub fn normalize_message_null_counts(header: &[u8], body: &[u8], schema: &Schema) -> Result<Vec<u8>> {
    let original = rtdb_arrow_ipc::root_as_message(header).map_err(invalid)?;
    let mut normalized = header.to_vec();
    nulls::normalize(&mut normalized, body, schema)?;
    revalidate_normalized_message(original, &normalized)?;
    Ok(normalized)
}

pub fn revalidate_normalized_message<'a>(original: rtdb_arrow_ipc::Message<'_>, metadata: &'a [u8]) -> Result<rtdb_arrow_ipc::Message<'a>> {
    let normalized = rtdb_arrow_ipc::root_as_message(metadata).map_err(invalid)?;
    let changed = || invalid("Arrow null-count normalization changed the admitted batch layout");
    let before = stream_batch_header(&original).ok_or_else(changed)?;
    let after = stream_batch_header(&normalized).ok_or_else(changed)?;
    let compression = |batch: rtdb_arrow_ipc::RecordBatch<'_>| batch.compression().map(|value| (value.method(), value.codec()));
    let dictionary = |message: rtdb_arrow_ipc::Message<'_>| message.header_as_dictionary_batch().map(|value| (value.id(), value.isDelta()));
    if !read_step::normalized_layout_preserved(
        original.version() == normalized.version(),
        original.header_type() == normalized.header_type(),
        original.bodyLength() == normalized.bodyLength(),
        dictionary(original) == dictionary(normalized),
        before.length() == after.length(),
        compression(before) == compression(after),
        before.buffers().into_iter().flatten().eq(after.buffers().into_iter().flatten()),
        before.nodes().into_iter().flatten().map(|node| node.length())
            .eq(after.nodes().into_iter().flatten().map(|node| node.length())),
        before.variadicBufferCounts().into_iter().flatten().eq(after.variadicBufferCounts().into_iter().flatten()),
    ) {
        return Err(changed());
    }
    Ok(normalized)
}

pub fn read_schema_message(bytes: &[u8]) -> Result<Schema> {
    crate::decimal::decode(schema_message_metadata(bytes)?)
}

/// Decodes an unframed IPC Schema message with full-width decimal scales.
/// The caller reserves metadata scratch before calling this function.
pub fn read_schema_header(bytes: &[u8]) -> Result<Schema> {
    decode_schema_message(rtdb_arrow_ipc::root_as_message(bytes).map_err(invalid)?)
}

pub fn decode_schema_message(message: rtdb_arrow_ipc::Message<'_>) -> Result<Schema> {
    crate::decimal::decode(message.header_as_schema().ok_or_else(|| invalid("Arrow message has no schema"))?)
}

/// Checks external decimal precision, bit width, endianness and reserved metadata recursively.
/// Every signed 32-bit scale is accepted; coefficients and other Arrow kinds are checked by their readers.
pub fn validate_decimal_metadata(schema: rtdb_arrow_ipc::Schema<'_>) -> Result<()> {
    crate::decimal::validate(schema)
}

pub fn schema_message_metadata(bytes: &[u8]) -> Result<rtdb_arrow_ipc::Schema<'_>> {
    let place = metadata_place(bytes, 0).map_err(|fault| message_fault(fault, "Arrow schema message is truncated"))?;
    rtdb_arrow_ipc::root_as_message(within(bytes, place)?).map_err(invalid)?.header_as_schema().ok_or_else(|| invalid("Arrow message has no schema"))
}
