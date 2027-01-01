//! Checked decoding for the Flight profile of Arrow IPC messages.

use std::{collections::BTreeMap, sync::Arc};

use arrow_buffer::Buffer;
use arrow_schema::{DataType, Fields, Schema, SchemaRef};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{FundedBatch, FundedColumn};
use rtdb_value::error::Anomaly;

use rtdb_ipc::{
    admission::{BufferLayoutError, Lz4FrameError, NOT_A_COUNT, check_lz4_frame, checked_buffer_layout, codec_workspace_bytes, retained_stream_schema_bound},
    admission_step::{checked_allocation_add, checked_allocation_mul},
    buffer_layout::LayoutFault,
    funded::sole_grant,
    read::{normalize_message_null_counts, read_schema_header, stream_batch_header, validate_decimal_metadata},
    read_step::{flat_field_matches, flat_nulls_match, flat_shape_matches, flat_validity_fits},
};

mod dictionary;
#[path = "flight_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod flight_step;
use flight_step::{self as step, FlatLayout, Payload};

#[derive(Debug)]
pub enum FlightDecodeError {
    Invalid(String),
    Admission(Anomaly),
}

fn invalid(message: impl rtdb_value::error::Wording) -> FlightDecodeError {
    FlightDecodeError::Invalid(message.worded())
}

fn arrow(error: impl std::fmt::Display) -> FlightDecodeError {
    invalid(error.to_string())
}

fn sized(bytes: Option<usize>) -> Result<usize, FlightDecodeError> {
    bytes.ok_or_else(|| invalid("Flight allocation size overflow"))
}

fn add(left: usize, right: usize) -> Result<usize, FlightDecodeError> { sized(checked_allocation_add(left, right)) }

fn mul(value: usize, factor: usize) -> Result<usize, FlightDecodeError> { sized(checked_allocation_mul(value, factor)) }

struct UploadSchema {
    schema: SchemaRef,
    reservation: Arc<MemoryReservation>,
}

impl UploadSchema {
    fn decode(header: &[u8], grant: &mut MemoryReservation) -> Result<Self, FlightDecodeError> {
        let schema = read_schema_header(header).map_err(FlightDecodeError::Admission)?;
        let bytes = retained_stream_schema_bound(&schema).map_err(FlightDecodeError::Admission)?;
        let reservation = grant.split_off(bytes).map_err(FlightDecodeError::Admission)?;
        Ok(Self { schema: Arc::new(schema), reservation })
    }
}

/// The grant of a message body, split from that of its message. An empty body needs none.
fn split_body(charge: &mut Arc<MemoryReservation>, bytes: usize) -> Result<Option<Arc<MemoryReservation>>, FlightDecodeError> {
    if bytes == 0 { return Ok(None); }
    let grant = sole_grant(charge).map_err(FlightDecodeError::Admission)?;
    grant.split_off(bytes).map(Some).map_err(FlightDecodeError::Admission)
}

/// The values that a dictionary message brings, before they change a generation.
struct DictionaryUpdate {
    id: i64,
    is_delta: bool,
    values: FundedColumn,
}

/// Passive Flight IPC decoder. A dictionary generation changes only after a funded update succeeds.
pub struct FlightDecoder {
    schema: Option<UploadSchema>,
    dictionaries: BTreeMap<i64, FundedColumn>,
    memory: Arc<MemoryBudget>,
}

impl FlightDecoder {
    pub fn new(memory: Arc<MemoryBudget>) -> Self { Self { schema: None, dictionaries: BTreeMap::new(), memory } }

    pub fn empty_batch(&self) -> Option<FundedBatch> {
        let schema = self.schema.as_ref().filter(|schema| !schema.schema.fields().is_empty())?;
        Some(FundedBatch::empty(Arc::clone(&schema.schema)).with_schema_reservation(Arc::clone(&schema.reservation)))
    }

    pub fn decode(&mut self, header: Bytes, body: Bytes) -> Result<Option<FundedBatch>, FlightDecodeError> {
        if header.is_empty() { return Ok(None); }
        self.decode_message(header, body)
    }

    fn decode_message(&mut self, header: Bytes, body: Bytes) -> Result<Option<FundedBatch>, FlightDecodeError> {
        let message = rtdb_arrow_ipc::root_as_message(&header).map_err(arrow)?;
        let schema = self.schema.as_ref().map(|schema| schema.schema.as_ref());
        let (bound, codec) = message_bound(&message, header.len(), &body, schema)?;
        let mut charge = self.memory.reserve(bound).map_err(FlightDecodeError::Admission)?;
        let codec_workspace = self.admit_codec(codec, &message, &body)?;
        let normalized = self.normalized(&message, &header, &body)?;
        let message = normalized_message(message, normalized.as_deref())?;
        let kind = payload_kind(message.header_type())?;
        match kind {
            Payload::Empty => Ok(None),
            Payload::Schema => self.open(&header, &mut charge).map(|()| None),
            Payload::Dictionary => {
                let update = self.read_dictionary(&message, body, charge)?;
                drop((codec_workspace, normalized, header));
                self.keep_dictionary(update).map(|()| None)
            }
            Payload::Batch => self.read_batch(&message, body, charge).map(Some),
        }
    }

    /// Reserves the workspace of the codec that the buffers of a message need, and reads the lengths that LZ4 frames state.
    fn admit_codec(
        &self, codec: Option<rtdb_arrow_ipc::CompressionType>, message: &rtdb_arrow_ipc::Message<'_>, body: &[u8],
    ) -> Result<Option<Arc<MemoryReservation>>, FlightDecodeError> {
        let Some(codec) = codec else { return Ok(None); };
        let workspace = codec_workspace_bytes(codec).ok_or_else(|| invalid("Unknown Arrow compression codec"))?;
        let workspace = self.memory.reserve(workspace).map_err(FlightDecodeError::Admission)?;
        if codec == rtdb_arrow_ipc::CompressionType::LZ4_FRAME { validate_lz4_lengths(message, body)?; }
        Ok(Some(workspace))
    }

    /// The header with the nulls of every node counted, where a node leaves them out.
    fn normalized(
        &self, message: &rtdb_arrow_ipc::Message<'_>, header: &[u8], body: &[u8],
    ) -> Result<Option<Vec<u8>>, FlightDecodeError> {
        let Some(upload) = &self.schema else { return Ok(None); };
        let uncounted = stream_batch_header(message).and_then(|batch| batch.nodes())
            .is_some_and(|nodes| nodes.iter().any(|node| step::is_uncounted(node.null_count())));
        if !uncounted { return Ok(None); }
        normalize_message_null_counts(header, body, &upload.schema).map(Some).map_err(FlightDecodeError::Admission)
    }

    fn open(&mut self, header: &[u8], charge: &mut Arc<MemoryReservation>) -> Result<(), FlightDecodeError> {
        if self.schema.is_some() { return Err(invalid("Flight upload contains more than one schema")); }
        let grant = sole_grant(charge).map_err(FlightDecodeError::Admission)?;
        self.schema = Some(UploadSchema::decode(header, grant)?);
        Ok(())
    }

    fn read_dictionary(
        &self, message: &rtdb_arrow_ipc::Message<'_>, body: Bytes, mut charge: Arc<MemoryReservation>,
    ) -> Result<DictionaryUpdate, FlightDecodeError> {
        let upload = self.schema.as_ref().ok_or_else(|| invalid("Dictionary arrived before schema"))?;
        let dictionary = message.header_as_dictionary_batch().ok_or_else(|| invalid("Invalid dictionary message"))?;
        let (id, is_delta) = (dictionary.id(), dictionary.isDelta());
        let body_charge = split_body(&mut charge, body.len())?;
        drop(charge);
        let values = dictionary::decode(
            dictionary, &upload.schema, &self.dictionaries, body, body_charge, &message.version(), &self.memory,
        )?;
        Ok(DictionaryUpdate { id, is_delta, values })
    }

    fn keep_dictionary(&mut self, update: DictionaryUpdate) -> Result<(), FlightDecodeError> {
        let DictionaryUpdate { id, is_delta, values } = update;
        let owner = if is_delta {
            let current = self.dictionaries.get(&id).ok_or_else(|| invalid(format!("No existing dictionary for delta dictionary with id '{id}'")))?;
            rtdb_columnar::kernel::concat(&[current, &values], &self.memory).map_err(FlightDecodeError::Admission)?
        } else {
            values
        };
        self.dictionaries.insert(id, owner);
        Ok(())
    }

    fn read_batch(
        &self, message: &rtdb_arrow_ipc::Message<'_>, body: Bytes, mut charge: Arc<MemoryReservation>,
    ) -> Result<FundedBatch, FlightDecodeError> {
        let upload = self.schema.as_ref().ok_or_else(|| invalid("Record batch arrived before schema"))?;
        let batch = message.header_as_record_batch().ok_or_else(|| arrow(arrow_schema::ArrowError::ParseError(
            "Unable to convert flight data header to a record batch".to_owned(),
        )))?;
        let body_charge = split_body(&mut charge, body.len())?;
        drop(charge);
        let raw_body = Buffer::from(body);
        let (body, body_owner) = match body_charge {
            Some(reservation) => rtdb_columnar::ipc::fund_ipc_body(&raw_body, reservation, None),
            None => (raw_body, None),
        };
        let funded = rtdb_columnar::ipc::decode_funded_record_batch(
            &body, body_owner.as_ref(), batch, Arc::clone(&upload.schema), &self.dictionaries, None, &message.version(), &self.memory, None,
        ).map_err(FlightDecodeError::Admission)?;
        Ok(funded.with_schema_reservation(Arc::clone(&upload.reservation)))
    }
}

/// The decoded lengths of the buffers of a batch, each judged when it is asked for. It adds up what they may allocate.
struct BufferLengths<'b, I> {
    body: &'b [u8],
    buffers: I,
    compression: Option<rtdb_arrow_ipc::CompressionType>,
    /// The codec, once a buffer needs it.
    codec: Option<rtdb_arrow_ipc::CompressionType>,
    bound: usize,
}

impl<I> BufferLengths<'_, I> {
    fn admit(&mut self, buffer: &rtdb_arrow_ipc::Buffer) -> Result<usize, FlightDecodeError> {
        let (_, decoded, decompresses) = buffer_layout(self.body, buffer, self.compression.is_some())?;
        if decompresses { self.codec = self.compression; }
        self.bound = add(self.bound, sized(step::buffer_charge(decoded))?)?;
        Ok(decoded)
    }
}

impl<'m, I: Iterator<Item = &'m rtdb_arrow_ipc::Buffer>> Iterator for BufferLengths<'_, I> {
    type Item = Result<usize, FlightDecodeError>;

    fn next(&mut self) -> Option<Self::Item> {
        let buffer = self.buffers.next()?;
        Some(self.admit(buffer))
    }
}

fn normalized_message<'a>(original: rtdb_arrow_ipc::Message<'a>, normalized: Option<&'a [u8]>)
    -> Result<rtdb_arrow_ipc::Message<'a>, FlightDecodeError>
{
    match normalized {
        Some(header) => rtdb_arrow_ipc::root_as_message(header).map_err(arrow),
        None => Ok(original),
    }
}

fn payload_kind(kind: rtdb_arrow_ipc::MessageHeader) -> Result<Payload, FlightDecodeError> {
    use rtdb_arrow_ipc::MessageHeader;
    step::payload(kind == MessageHeader::NONE, kind == MessageHeader::Schema,
        kind == MessageHeader::DictionaryBatch, kind == MessageHeader::RecordBatch)
        .ok_or_else(|| invalid("Unexpected Arrow Flight payload"))
}

fn message_bound(
    message: &rtdb_arrow_ipc::Message<'_>, header_len: usize, body: &[u8], schema: Option<&Schema>,
) -> Result<(usize, Option<rtdb_arrow_ipc::CompressionType>), FlightDecodeError> {
    if let Some(schema) = message.header_as_schema() { validate_decimal_metadata(schema).map_err(FlightDecodeError::Admission)?; }
    let declared_body = body.get(..usize::try_from(message.bodyLength()).map_err(arrow)?)
        .ok_or_else(|| invalid("Arrow message body is truncated"))?;
    let bound = sized(step::header_charge(header_len))?;
    let Some(batch) = stream_batch_header(message) else { return Ok((bound, None)); };
    let bound = add(bound, sized(step::body_charge(body.len()))?)?;
    batch_bound(message, batch, declared_body, schema, bound)
}

fn batch_bound(
    message: &rtdb_arrow_ipc::Message<'_>, batch: rtdb_arrow_ipc::RecordBatch<'_>,
    declared_body: &[u8], schema: Option<&Schema>, bound: usize,
) -> Result<(usize, Option<rtdb_arrow_ipc::CompressionType>), FlightDecodeError> {
    let compression = batch.compression().map(body_codec).transpose()?;
    let nodes = batch.nodes().ok_or_else(|| invalid("Arrow batch has no field nodes"))?;
    let buffers = batch.buffers().ok_or_else(|| invalid("Arrow batch has no buffers"))?;
    let rows = usize::try_from(batch.length()).map_err(arrow)?;
    let mut lengths = BufferLengths { body: declared_body, buffers: buffers.iter(), compression, codec: None, bound };
    let record = record_fields(message, schema);
    let dictionary = dictionary_value(message, schema);
    let descriptors = if let Some(columns) = step::flat_columns(record.map(|fields| fields.len()), dictionary.is_some()) {
        if !flat_shape_matches(nodes.len(), columns, step::variadic_count(batch.variadicBufferCounts().map(|counts| counts.len()))) {
            return Err(invalid("Arrow flat batch does not match its schema"));
        }
        let fields = flat_fields(record).chain(dictionary);
        flat_bound(fields.zip(nodes.iter()), rows, &mut lengths)?
    } else {
        nested_bound(nodes.iter(), rows, &mut lengths)?
    };
    Ok((add(lengths.bound, descriptors)?, lengths.codec))
}

fn flat_fields(record: Option<&Fields>) -> impl Iterator<Item = (FlatLayout, usize)> {
    record.into_iter().flat_map(|fields| fields.iter()).filter_map(|field| {
        flat_layout(field.data_type()).map(|layout| (layout, field.size()))
    })
}

fn body_codec(compression: rtdb_arrow_ipc::BodyCompression<'_>) -> Result<rtdb_arrow_ipc::CompressionType, FlightDecodeError> {
    if compression.method() != rtdb_arrow_ipc::BodyCompressionMethod::BUFFER {
        return Err(invalid("Unknown Arrow compression method"));
    }
    match compression.codec() {
        codec @ (rtdb_arrow_ipc::CompressionType::LZ4_FRAME | rtdb_arrow_ipc::CompressionType::ZSTD) => Ok(codec),
        _ => Err(invalid("Unknown Arrow compression codec")),
    }
}

/// The fields of a record batch whose every column is flat.
fn record_fields<'s>(message: &rtdb_arrow_ipc::Message<'_>, schema: Option<&'s Schema>) -> Option<&'s Fields> {
    schema.filter(|schema| {
        message.header_type() == rtdb_arrow_ipc::MessageHeader::RecordBatch
            && schema.fields().iter().all(|field| flat_layout(field.data_type()).is_some())
    }).map(Schema::fields)
}

/// The layout and the size of the field whose flat values a whole dictionary holds.
fn dictionary_value(message: &rtdb_arrow_ipc::Message<'_>, schema: Option<&Schema>) -> Option<(FlatLayout, usize)> {
    schema.zip(message.header_as_dictionary_batch())
        .filter(|(_, dictionary)| step::whole_dictionary(message.version() == rtdb_arrow_ipc::MetadataVersion::V5, dictionary.isDelta()))
        .and_then(|(schema, dictionary)| dictionary::field(schema, dictionary.id()))
        .and_then(|field| match field.data_type() {
            DataType::Dictionary(_, values) => flat_layout(values).map(|layout| (layout, field.size())),
            _ => None,
        })
}

/// What the descriptors of flat columns may allocate. The columns take every buffer of the batch.
fn flat_bound<'m>(
    columns: impl Iterator<Item = ((FlatLayout, usize), &'m rtdb_arrow_ipc::FieldNode)>, rows: usize,
    lengths: &mut BufferLengths<'_, impl ExactSizeIterator<Item = &'m rtdb_arrow_ipc::Buffer>>,
) -> Result<usize, FlightDecodeError> {
    let mut descriptors = 0;
    for ((layout, field_size), node) in columns {
        check_flat_column(&layout, node, rows, lengths)?;
        descriptors = add(descriptors, sized(step::column_charge(field_size))?)?;
    }
    if lengths.buffers.len() != 0 { return Err(invalid("Arrow flat batch has extra buffers")); }
    Ok(descriptors)
}

fn check_flat_column(
    layout: &FlatLayout, node: &rtdb_arrow_ipc::FieldNode, rows: usize, lengths: &mut impl Iterator<Item = Result<usize, FlightDecodeError>>,
) -> Result<(), FlightDecodeError> {
    let nulls = node.null_count();
    if !flat_field_matches(usize::try_from(node.length()).map_err(arrow)?, rows, nulls) {
        return Err(invalid("Arrow flat field node does not match its batch length"));
    }
    let bitmap = step::bitmap_bytes(rows);
    if step::has_validity(layout) && !flat_validity_fits(nulls, require_buffer(lengths, 0)?, bitmap) {
        return Err(invalid("Arrow flat buffer is shorter than its layout requires"));
    }
    take_values(layout, rows, bitmap, nulls, node.length(), lengths)
}

fn take_values(
    layout: &FlatLayout, rows: usize, bitmap: usize, nulls: i64, length: i64,
    lengths: &mut impl Iterator<Item = Result<usize, FlightDecodeError>>,
) -> Result<(), FlightDecodeError> {
    match *layout {
        FlatLayout::Null => check_null_column(nulls, length),
        FlatLayout::Bits => require_buffer(lengths, bitmap).map(drop),
        FlatLayout::Fixed(width) => require_buffer(lengths, mul(rows, width)?).map(drop),
        FlatLayout::Offsets(width) => require_offsets(lengths, rows, width),
    }
}

fn check_null_column(nulls: i64, length: i64) -> Result<(), FlightDecodeError> {
    if !flat_nulls_match(nulls, length) { return Err(invalid("Arrow Null field must have one null for each row")); }
    Ok(())
}

/// Takes the offsets of a column and the bytes that they cut.
fn require_offsets(
    lengths: &mut impl Iterator<Item = Result<usize, FlightDecodeError>>, rows: usize, width: usize,
) -> Result<(), FlightDecodeError> {
    let offsets = require_buffer(lengths, sized(step::least_offsets(rows, width))?)?;
    if !step::whole_offsets(offsets, width) { return Err(invalid("Arrow flat offsets do not match their width")); }
    require_buffer(lengths, 0).map(drop)
}

/// What the descriptors of columns with children may allocate, by the lengths of their nodes.
fn nested_bound<'m>(
    mut nodes: impl Iterator<Item = &'m rtdb_arrow_ipc::FieldNode>, rows: usize,
    lengths: &mut impl Iterator<Item = Result<usize, FlightDecodeError>>,
) -> Result<usize, FlightDecodeError> {
    for length in lengths { length?; }
    let nodes_bound = nodes.try_fold(0, |total, node| {
        add(total, sized(step::node_charge(usize::try_from(node.length()).map_err(arrow)?))?)
    })?;
    // A batch can declare logical rows without field nodes, as with an empty schema.
    Ok(nodes_bound.max(sized(step::node_charge(rows))?))
}

fn flat_layout(data_type: &DataType) -> Option<FlatLayout> {
    match data_type {
        DataType::Null => Some(FlatLayout::Null),
        DataType::Boolean => Some(FlatLayout::Bits),
        DataType::Binary | DataType::Utf8 => Some(FlatLayout::Offsets(4)),
        DataType::LargeBinary | DataType::LargeUtf8 => Some(FlatLayout::Offsets(8)),
        data_type => fixed_width(data_type).map(FlatLayout::Fixed),
    }
}

fn fixed_width(data_type: &DataType) -> Option<usize> {
    match data_type {
        DataType::FixedSizeBinary(width) => step::binary_width(*width),
        DataType::Dictionary(keys, _) if keys.is_dictionary_key_type() => keys.primitive_width(),
        data_type => data_type.primitive_width(),
    }
}

fn require_buffer(lengths: &mut impl Iterator<Item = Result<usize, FlightDecodeError>>, minimum: usize) -> Result<usize, FlightDecodeError> {
    let length = lengths.next().ok_or_else(|| invalid("Arrow flat batch is missing a buffer"))??;
    if !step::holds_layout(length, minimum) { return Err(invalid("Arrow flat buffer is shorter than its layout requires")); }
    Ok(length)
}

fn buffer_layout(
    body: &[u8], buffer: &rtdb_arrow_ipc::Buffer, compressed: bool,
) -> Result<(std::ops::Range<usize>, usize, bool), FlightDecodeError> {
    checked_buffer_layout(buffer, body.len(), compressed, |start| {
        let prefix = step::prefix_end(start, body.len()).and_then(|end| body.get(start..end)).and_then(|bytes| bytes.first_chunk());
        prefix.map(|prefix| i64::from_le_bytes(*prefix)).ok_or_else(|| invalid("Compressed Arrow buffer has no length"))
    }).map_err(layout_error)
}

fn layout_error(error: BufferLayoutError<FlightDecodeError>) -> FlightDecodeError {
    match error {
        BufferLayoutError::Unfit(LayoutFault::NotACount) => invalid(NOT_A_COUNT),
        BufferLayoutError::Unfit(LayoutFault::Overflow) => invalid("Flight allocation size overflow"),
        BufferLayoutError::Unfit(LayoutFault::Outside) => invalid("Arrow buffer exceeds message body"),
        BufferLayoutError::Unfit(LayoutFault::MissingPrefix) => invalid("Compressed Arrow buffer has no length"),
        BufferLayoutError::Read(error) => error,
    }
}

fn validate_lz4_lengths(message: &rtdb_arrow_ipc::Message<'_>, body: &[u8]) -> Result<(), FlightDecodeError> {
    let buffers = stream_batch_header(message).and_then(|batch| batch.buffers()).ok_or_else(|| invalid("Arrow batch has no buffers"))?;
    for buffer in buffers {
        let (span, expected, decompresses) = buffer_layout(body, buffer, true)?;
        if !decompresses { continue; }
        let frame = body.get(span.start + 8..span.end).ok_or_else(|| invalid("Arrow buffer exceeds message body"))?;
        check_lz4_frame(frame, expected).map_err(|error| match error {
            Lz4FrameError::Read(error) => arrow(error),
            Lz4FrameError::Oversize | Lz4FrameError::Short => invalid("LZ4 data differs from its declared Arrow buffer length"),
        })?;
    }
    Ok(())
}
