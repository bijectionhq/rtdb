//! Checked decoding for the Flight profile of Arrow IPC messages.

use std::{collections::BTreeMap, sync::Arc};

use arrow_buffer::Buffer;
use arrow_schema::{DataType, Schema, SchemaRef};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{FundedBatch, FundedColumn};
use rtdb_value::error::Anomaly;

use super::{
    admission::{BufferLayoutError, Lz4FrameError, NOT_A_COUNT, check_lz4_frame, checked_buffer_layout, codec_workspace_bytes},
    buffer_layout::LayoutFault,
    funded::sole_grant,
    read::stream_batch_header,
};

mod dictionary;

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

fn add(left: usize, right: usize) -> Result<usize, FlightDecodeError> {
    left.checked_add(right).ok_or_else(|| invalid("Flight allocation size overflow"))
}

fn mul(value: usize, factor: usize) -> Result<usize, FlightDecodeError> {
    value.checked_mul(factor).ok_or_else(|| invalid("Flight allocation size overflow"))
}

struct UploadSchema {
    schema: SchemaRef,
    reservation: Arc<MemoryReservation>,
}

impl UploadSchema {
    fn decode(header: &[u8], grant: &mut MemoryReservation) -> Result<Self, FlightDecodeError> {
        let schema = super::read_schema_header(header).map_err(FlightDecodeError::Admission)?;
        let bytes = add(128, mul(schema.metadata().capacity(), 64)?)?;
        let bytes = schema.metadata().iter().try_fold(bytes, |bytes, (key, value)| {
            add(bytes, add(key.capacity(), value.capacity())?)
        })?;
        let bytes = schema.fields().iter().try_fold(bytes, |bytes, field| add(bytes, add(field.size(), 32)?))?;
        let reservation = grant.split_off(bytes).map_err(FlightDecodeError::Admission)?;
        Ok(Self { schema: Arc::new(schema), reservation })
    }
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
        let message = arrow_ipc::root_as_message(&header).map_err(arrow)?;
        let schema = self.schema.as_ref().map(|schema| schema.schema.as_ref());
        let (bound, codec) = message_bound(&message, header.len(), &body, schema)?;
        let mut charge = self.memory.reserve(bound).map_err(FlightDecodeError::Admission)?;
        let grant = sole_grant(&mut charge).map_err(FlightDecodeError::Admission)?;
        let codec_workspace = codec.map(|codec| {
            let workspace = codec_workspace_bytes(codec).ok_or_else(|| invalid("Unknown Arrow compression codec"))?;
            self.memory.reserve(workspace).map_err(FlightDecodeError::Admission)
        }).transpose()?;
        if codec == Some(arrow_ipc::CompressionType::LZ4_FRAME) {
            validate_lz4_lengths(&message, &body)?;
        }
        let normalized = if let Some(schema) = schema
            && stream_batch_header(&message).and_then(|batch| batch.nodes())
                .is_some_and(|nodes| nodes.iter().any(|node| node.null_count() < 0))
        {
            Some(super::read::normalize_message_null_counts(&header, &body, schema).map_err(FlightDecodeError::Admission)?)
        } else { None };
        let message = match &normalized {
            Some(header) => arrow_ipc::root_as_message(header).map_err(arrow)?,
            None => message,
        };
        match message.header_type() {
            arrow_ipc::MessageHeader::NONE => Ok(None),
            arrow_ipc::MessageHeader::Schema => {
                if self.schema.is_some() { return Err(invalid("Flight upload contains more than one schema")); }
                self.schema = Some(UploadSchema::decode(&header, grant)?);
                Ok(None)
            }
            arrow_ipc::MessageHeader::DictionaryBatch => {
                let schema = self.schema.as_ref().ok_or_else(|| invalid("Dictionary arrived before schema"))?;
                let dictionary = message.header_as_dictionary_batch().ok_or_else(|| invalid("Invalid dictionary message"))?;
                let id = dictionary.id();
                let is_delta = dictionary.isDelta();
                let body_charge = if body.is_empty() {
                    None
                } else {
                    Some(grant.split_off(body.len()).map_err(FlightDecodeError::Admission)?)
                };
                drop(charge);
                let incoming = dictionary::decode(
                    dictionary,
                    &schema.schema,
                    &self.dictionaries,
                    body,
                    body_charge,
                    &message.version(),
                    &self.memory,
                )?;
                drop(codec_workspace);
                drop(normalized);
                drop(header);
                let owner = if is_delta {
                    let current = self.dictionaries.get(&id).ok_or_else(|| invalid(format!("No existing dictionary for delta dictionary with id '{id}'")))?;
                    rtdb_columnar::kernel::concat(&[current, &incoming], &self.memory).map_err(FlightDecodeError::Admission)?
                } else {
                    incoming
                };
                self.dictionaries.insert(id, owner);
                Ok(None)
            }
            arrow_ipc::MessageHeader::RecordBatch => {
                let schema = self.schema.as_ref().ok_or_else(|| invalid("Record batch arrived before schema"))?;
                let batch = message.header_as_record_batch().ok_or_else(|| arrow(arrow_schema::ArrowError::ParseError(
                    "Unable to convert flight data header to a record batch".to_owned(),
                )))?;
                let body_charge = if body.is_empty() {
                    None
                } else {
                    Some(grant.split_off(body.len()).map_err(FlightDecodeError::Admission)?)
                };
                drop(charge);
                let raw_body = Buffer::from(body);
                let (body, body_owner) = match body_charge {
                    Some(reservation) => rtdb_columnar::ipc::fund_ipc_body(&raw_body, reservation, None),
                    None => (raw_body, None),
                };
                let funded = rtdb_columnar::ipc::decode_funded_record_batch(
                    &body,
                    body_owner.as_ref(),
                    batch,
                    Arc::clone(&schema.schema),
                    &self.dictionaries,
                    None,
                    &message.version(),
                    &self.memory,
                    None,
                )
                .map_err(FlightDecodeError::Admission)?;
                drop(codec_workspace);
                Ok(Some(funded.with_schema_reservation(Arc::clone(&schema.reservation))))
            }
            _ => Err(invalid("Unexpected Arrow Flight payload")),
        }
    }
}
fn message_bound(
    message: &arrow_ipc::Message<'_>, header_len: usize, body: &[u8], schema: Option<&Schema>,
) -> Result<(usize, Option<arrow_ipc::CompressionType>), FlightDecodeError> {
    if let Some(schema) = message.header_as_schema() { super::validate_decimal_metadata(schema).map_err(FlightDecodeError::Admission)?; }
    let declared_body = body.get(..usize::try_from(message.bodyLength()).map_err(arrow)?)
        .ok_or_else(|| invalid("Arrow message body is truncated"))?;
    let mut bound = add(8192, mul(header_len, 64)?)?;
    let Some(batch) = stream_batch_header(message) else { return Ok((bound, None)); };
    // A misaligned body can require a full copy rounded to 64 bytes by Arrow.
    bound = add(bound, add(body.len(), 63)?)?;

    let compression = batch.compression().map(|compression| {
        if compression.method() != arrow_ipc::BodyCompressionMethod::BUFFER {
            return Err(invalid("Unknown Arrow compression method"));
        }
        match compression.codec() {
            codec @ (arrow_ipc::CompressionType::LZ4_FRAME | arrow_ipc::CompressionType::ZSTD) => Ok(codec),
            _ => Err(invalid("Unknown Arrow compression codec")),
        }
    }).transpose()?;
    let nodes = batch.nodes().ok_or_else(|| invalid("Arrow batch has no field nodes"))?;
    let buffers = batch.buffers().ok_or_else(|| invalid("Arrow batch has no buffers"))?;
    let rows = usize::try_from(batch.length()).map_err(arrow)?;
    let mut codec = None;
    let mut lengths = buffers.iter().map(|buffer| {
        let (_, decoded, decompresses) = buffer_layout(declared_body, buffer, compression.is_some())?;
        if decompresses { codec = compression; }
        // Decompressed storage, a possible alignment copy, and allocation rounding.
        bound = add(bound, add(mul(decoded, 4)?, 512)?)?;
        Ok(decoded)
    });

    let record_fields = schema.filter(|schema| {
        message.header_type() == arrow_ipc::MessageHeader::RecordBatch
            && schema.fields().iter().all(|field| flat_layout(field.data_type()).is_some())
    }).map(Schema::fields);
    let dictionary_value = schema.zip(message.header_as_dictionary_batch())
        .filter(|(_, dictionary)| message.version() == arrow_ipc::MetadataVersion::V5 && !dictionary.isDelta())
        .and_then(|(schema, dictionary)| dictionary::field(schema, dictionary.id()))
        .and_then(|field| match field.data_type() {
            DataType::Dictionary(_, values) => flat_layout(values).map(|layout| (layout, field.size())),
            _ => None,
        });
    let flat_columns = record_fields.map(|fields| fields.len()).or_else(|| dictionary_value.as_ref().map(|_| 1));
    let descriptor_bound = if let Some(columns) = flat_columns {
        if nodes.len() != columns || batch.variadicBufferCounts().is_some_and(|counts| !counts.is_empty()) {
            return Err(invalid("Arrow flat batch does not match its schema"));
        }
        let fields = record_fields.into_iter().flat_map(|fields| fields.iter()).filter_map(|field| {
            // `record_fields` holds the fields of a schema whose every field is flat.
            flat_layout(field.data_type()).map(|layout| (layout, field.size()))
        }).chain(dictionary_value);
        let mut descriptors = 0;
        for ((layout, field_size), node) in fields.zip(nodes) {
            let nulls = node.null_count();
            if usize::try_from(node.length()).map_err(arrow)? != rows
                || nulls != -1 && usize::try_from(nulls).map_or(true, |nulls| nulls > rows)
            {
                return Err(invalid("Arrow flat field node does not match its batch length"));
            }
            let bitmap = rows.div_ceil(8);
            if !matches!(layout, FlatLayout::Null) {
                let validity = require_buffer(&mut lengths, if nulls > 0 { bitmap } else { 0 })?;
                if nulls == -1 && validity != 0 && validity < bitmap {
                    return Err(invalid("Arrow flat buffer is shorter than its layout requires"));
                }
            }
            match layout {
                FlatLayout::Null if nulls != -1 && nulls != node.length() => {
                    return Err(invalid("Arrow Null field must have one null for each row"));
                }
                FlatLayout::Null => {}
                FlatLayout::Bits => { require_buffer(&mut lengths, bitmap)?; }
                FlatLayout::Fixed(width) => { require_buffer(&mut lengths, mul(rows, width)?)?; }
                FlatLayout::Offsets(width) => {
                    let offsets = require_buffer(&mut lengths, if rows == 0 { 0 } else { mul(add(rows, 1)?, width)? })?;
                    if offsets % width != 0 { return Err(invalid("Arrow flat offsets do not match their width")); }
                    require_buffer(&mut lengths, 0)?;
                }
            }
            // Flat arrays and their ownership wrappers allocate descriptors per field.
            descriptors = add(descriptors, add(4096, mul(field_size, 8)?)?)?;
        }
        if lengths.len() != 0 { return Err(invalid("Arrow flat batch has extra buffers")); }
        descriptors
    } else {
        for length in lengths { length?; }
        let nodes_bound = nodes.iter().try_fold(0, |total, node| {
            add(total, mul(add(usize::try_from(node.length()).map_err(arrow)?, 1)?, 4096)?)
        })?;
        // A batch can declare logical rows without field nodes, as with an empty schema.
        nodes_bound.max(mul(add(rows, 1)?, 4096)?)
    };
    Ok((add(bound, descriptor_bound)?, codec))
}

enum FlatLayout { Null, Bits, Fixed(usize), Offsets(usize) }

fn flat_layout(data_type: &DataType) -> Option<FlatLayout> {
    match data_type {
        DataType::Null => Some(FlatLayout::Null),
        DataType::Boolean => Some(FlatLayout::Bits),
        DataType::Binary | DataType::Utf8 => Some(FlatLayout::Offsets(4)),
        DataType::LargeBinary | DataType::LargeUtf8 => Some(FlatLayout::Offsets(8)),
        DataType::FixedSizeBinary(width) => usize::try_from(*width).ok().map(FlatLayout::Fixed),
        DataType::Dictionary(keys, _) if keys.is_dictionary_key_type() => keys.primitive_width().map(FlatLayout::Fixed),
        data_type => data_type.primitive_width().map(FlatLayout::Fixed),
    }
}

fn require_buffer(lengths: &mut impl Iterator<Item = Result<usize, FlightDecodeError>>, minimum: usize) -> Result<usize, FlightDecodeError> {
    let length = lengths.next().ok_or_else(|| invalid("Arrow flat batch is missing a buffer"))??;
    if length < minimum { return Err(invalid("Arrow flat buffer is shorter than its layout requires")); }
    Ok(length)
}

fn buffer_layout(
    body: &[u8], buffer: &arrow_ipc::Buffer, compressed: bool,
) -> Result<(std::ops::Range<usize>, usize, bool), FlightDecodeError> {
    checked_buffer_layout(buffer, body.len(), compressed, |start| {
        let prefix = body.get(start..).and_then(|rest| rest.first_chunk());
        prefix.map(|prefix| i64::from_le_bytes(*prefix)).ok_or_else(|| invalid("Compressed Arrow buffer has no length"))
    }).map_err(|error| match error {
        BufferLayoutError::Unfit(LayoutFault::NotACount) => invalid(NOT_A_COUNT),
        BufferLayoutError::Unfit(LayoutFault::Overflow) => invalid("Flight allocation size overflow"),
        BufferLayoutError::Unfit(LayoutFault::Outside) => invalid("Arrow buffer exceeds message body"),
        BufferLayoutError::Unfit(LayoutFault::MissingPrefix) => invalid("Compressed Arrow buffer has no length"),
        BufferLayoutError::Read(error) => error,
    })
}

fn validate_lz4_lengths(message: &arrow_ipc::Message<'_>, body: &[u8]) -> Result<(), FlightDecodeError> {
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
