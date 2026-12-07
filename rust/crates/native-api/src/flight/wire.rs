use std::{collections::HashMap, sync::Arc};
#[cfg(test)]
use arrow_array::ArrayRef;
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_flight::FlightData;
use arrow_ipc::writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use arrow_schema::{DataType, Schema, SchemaRef};
use bytes::Bytes;
use rtdb_columnar::{FundedBatch, FundedColumn, OwnedBatch};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::ipc::normalize_stream_slices;
use rtdb_columnar::query_arguments::{ParameterTypes, validate_argument_columns};
use rtdb_value::logical::LogicalType;
#[cfg(test)]
use rtdb_value::value::Value;
use tokio::sync::OnceCell;
use tonic::Status;
use super::error::{arrow, invalid, status};

mod dictionary;

struct RetainedBytes { bytes: Bytes, _reservation: Arc<MemoryReservation> }
impl AsRef<[u8]> for RetainedBytes { fn as_ref(&self) -> &[u8] { &self.bytes } }
pub fn retain(bytes: impl Into<Bytes>, reservation: Arc<MemoryReservation>) -> Bytes { Bytes::from_owner(RetainedBytes { bytes: bytes.into(), _reservation: reservation }) }
pub fn add(left: usize, right: usize) -> Result<usize, Status> { left.checked_add(right).ok_or_else(|| invalid("Flight allocation size overflow")) }
pub fn mul(value: usize, factor: usize) -> Result<usize, Status> { value.checked_mul(factor).ok_or_else(|| invalid("Flight allocation size overflow")) }
pub fn schema_bound(schema: &Schema) -> Result<usize, Status> {
    rtdb_columnar::query_arguments::schema_bound(schema).map_err(|error| invalid(error.to_string()))
}
pub struct OwnedSchema { schema: Schema, reservation: Arc<MemoryReservation> }
impl std::ops::Deref for OwnedSchema { type Target = Schema; fn deref(&self) -> &Schema { &self.schema } }
impl OwnedSchema {
    pub fn build(bound: usize, memory: &Arc<MemoryBudget>, build: impl FnOnce() -> Result<Schema, Status>) -> Result<Self, Status> {
        let reservation = memory.reserve(bound).map_err(status)?;
        Ok(Self { schema: build()?, reservation })
    }
    pub fn empty(memory: &Arc<MemoryBudget>) -> Result<Self, Status> { Self::build(8192, memory, || Ok(Schema::empty())) }
    pub fn into_declared(self) -> rtdb_columnar::DeclaredSchema {
        rtdb_columnar::DeclaredSchema::with_reservation(self.schema, self.reservation)
    }
}
pub fn plan_schema(schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>) -> Result<OwnedSchema, Status> {
    let bound = schema.fields().iter().try_fold(8192, |bytes, field| add(bytes, add(mul(add(field.name.len(), field.data_type.retained_bytes().map_err(status)?)?, 64)?, 4096)?))?;
    OwnedSchema::build(bound, memory, || Ok(Schema::new(schema.fields().iter().map(|field| rtdb_columnar::to_field(&field.name, &field.data_type).map_err(status)).collect::<Result<Vec<_>, _>>()?)))
}
pub fn schema_message(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
    let charge = memory.reserve(schema_bound(schema)?).map_err(status)?;
    Ok(retain(rtdb_format::ipc::write_schema_message_with_options(schema, &IpcWriteOptions::default()).map_err(status)?, charge))
}
pub fn schema_data(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<FlightData, Status> {
    let charge = memory.reserve(schema_bound(schema)?).map_err(status)?;
    Ok(FlightData { data_header: retain(rtdb_format::ipc::write_schema_header_with_options(schema, &IpcWriteOptions::default()).map_err(status)?, charge), ..Default::default() })
}
pub(crate) fn reserve_batch(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>, Status> {
    memory.reserve(batch_bound(batch)?).map_err(status)
}
pub fn batch_bound(batch: &RecordBatch) -> Result<usize, Status> {
    add(mul(batch.get_array_memory_size(), 4)?, schema_bound(batch.schema().as_ref())?)
}

struct EncodedIpcBytes {
    bytes: Vec<u8>,
    _reservation: Arc<std::sync::OnceLock<MemoryReservation>>,
}

impl AsRef<[u8]> for EncodedIpcBytes {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

pub struct Encoder { schema: SchemaRef, _reservation: Arc<MemoryReservation>, dictionary_count: usize, compression: CompressionContext }
impl Encoder {
    pub fn new(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self, Status> {
        let reservation = memory.reserve(schema_bound(schema)?).map_err(status)?;
        let dictionary_count = schema.flattened_fields().iter()
            .filter(|field| matches!(field.data_type(), DataType::Dictionary(..))).count();
        Ok(Self { schema: Arc::new(schema.clone()), _reservation: reservation, dictionary_count, compression: CompressionContext::default() })
    }
    pub fn batch(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Vec<FlightData>, Status> {
        if batch.schema().as_ref() != self.schema.as_ref() { return Err(invalid("Flight batch schema differs from its declared schema")); }
        self.encode_reserved(batch, reserve_batch(batch, memory)?)
    }
    pub fn declared_batch(&mut self, batch: &rtdb_columnar::DeclaredBatch, memory: &Arc<MemoryBudget>) -> Result<Vec<FlightData>, Status> {
        if batch.declared_schema().as_ref() != self.schema.as_ref() { return Err(invalid("Flight batch schema differs from its declared schema")); }
        self.encode_reserved(batch.batch(), reserve_batch(batch.batch(), memory)?)
    }
    pub fn reserved_singleton(&mut self, batch: RecordBatch, charge: Arc<MemoryReservation>, bound: usize) -> Result<Vec<FlightData>, Status> {
        if batch.schema().as_ref() != self.schema.as_ref() { return Err(invalid("Flight batch schema differs from its declared schema")); }
        if charge.bytes() < bound { return Err(invalid("Flight batch exceeds its reservation")); }
        self.encode_reserved(batch, charge)
    }
    fn encode_reserved(&mut self, batch: impl std::borrow::Borrow<RecordBatch>, charge: Arc<MemoryReservation>) -> Result<Vec<FlightData>, Status> {
        use std::{mem::size_of, sync::OnceLock};

        let mut charge = Arc::try_unwrap(charge)
            .map_err(|_| Status::internal("Flight batch encoding requires an exclusive reservation"))?;
        let (dictionaries, data) = {
            let mut tracker = DictionaryTracker::new(false);
            for _ in 0..self.dictionary_count { tracker.next_dict_id(); }
            let normalized = normalize_stream_slices(batch.borrow()).map_err(status)?;
            IpcDataGenerator::default()
                .encode(&normalized, &mut tracker, &IpcWriteOptions::default(), &mut self.compression)
                .map_err(arrow)?
        };
        drop(batch);

        let reservation = Arc::new(OnceLock::new());
        let mut frames = Vec::with_capacity(add(dictionaries.len(), 1)?);
        let bytes_owner = size_of::<EncodedIpcBytes>() + size_of::<usize>();
        let reservation_owner = size_of::<OnceLock<MemoryReservation>>() + 2 * size_of::<usize>();
        let mut retained = add(mul(frames.capacity(), size_of::<FlightData>())?, reservation_owner)?;
        for encoded in dictionaries.into_iter().chain(std::iter::once(data)) {
            retained = add(retained, add(encoded.ipc_message.capacity(), encoded.arrow_data.capacity())?)?;
            retained = add(retained, 2 * bytes_owner)?;
            frames.push(FlightData {
                data_header: Bytes::from_owner(EncodedIpcBytes {
                    bytes: encoded.ipc_message,
                    _reservation: Arc::clone(&reservation),
                }),
                data_body: Bytes::from_owner(EncodedIpcBytes {
                    bytes: encoded.arrow_data,
                    _reservation: Arc::clone(&reservation),
                }),
                ..Default::default()
            });
        }
        charge.shrink_to(retained)
            .map_err(|_| Status::internal("Flight IPC output exceeds its encoding reservation"))?;
        reservation.set(charge).expect("Flight IPC output reservation is installed once");
        Ok(frames)
    }
}
struct UploadSchema {
    schema: SchemaRef,
    reservation: Arc<MemoryReservation>,
}

impl UploadSchema {
    fn decode(header: &[u8], grant: &mut MemoryReservation) -> Result<Self, Status> {
        let schema = rtdb_format::ipc::read_schema_header(header).map_err(status)?;
        let bytes = add(128, mul(schema.metadata().capacity(), 64)?)?;
        let bytes = schema.metadata().iter().try_fold(bytes, |bytes, (key, value)| {
            add(bytes, add(key.capacity(), value.capacity())?)
        })?;
        let bytes = schema.fields().iter().try_fold(bytes, |bytes, field| add(bytes, add(field.size(), 32)?))?;
        let reservation = grant.split_off(bytes).map_err(status)?;
        Ok(Self { schema: Arc::new(schema), reservation })
    }
}

pub struct Decoder {
    schema: Option<UploadSchema>,
    dictionaries: HashMap<i64, FundedColumn>,
    memory: Arc<MemoryBudget>,
}

impl Decoder {
    pub fn new(memory: Arc<MemoryBudget>) -> Self { Self { schema: None, dictionaries: HashMap::new(), memory } }

    pub fn empty_batch(&self) -> Result<Option<OwnedBatch>, Status> {
        let Some(schema) = self.schema.as_ref().filter(|schema| !schema.schema.fields().is_empty()) else { return Ok(None); };
        let funded = FundedBatch::empty(Arc::clone(&schema.schema));
        Ok(Some(
            OwnedBatch::with_funded_columns(
                funded.as_record_batch().clone(),
                Arc::new(self.memory.empty_reservation()),
            )
            .with_schema_reservation(Arc::clone(&schema.reservation)),
        ))
    }

    pub fn decode(&mut self, data: FlightData) -> Result<Option<OwnedBatch>, Status> {
        if data.data_header.is_empty() { return Ok(None); }
        let message = arrow_ipc::root_as_message(&data.data_header).map_err(arrow)?;
        let schema = self.schema.as_ref().map(|schema| schema.schema.as_ref());
        let (bound, codec) = message_bound(&message, data.data_header.len(), &data.data_body, schema)?;
        let mut charge = self.memory.reserve(bound).map_err(status)?;
        let grant = Arc::get_mut(&mut charge).expect("Flight message owns its grant");
        let codec_workspace = codec.map(|codec| self.memory.reserve(codec_workspace(codec))).transpose().map_err(status)?;
        if codec == Some(arrow_ipc::CompressionType::LZ4_FRAME) {
            validate_lz4_lengths(&message, &data.data_body)?;
        }
        let normalized = if let Some(schema) = schema
            && message_batch(&message).and_then(|batch| batch.nodes())
                .is_some_and(|nodes| nodes.iter().any(|node| node.null_count() < 0))
        {
            Some(rtdb_format::ipc::normalize_message_null_counts(&data.data_header, &data.data_body, schema).map_err(status)?)
        } else { None };
        let message = match &normalized {
            Some(header) => arrow_ipc::root_as_message(header).map_err(arrow)?,
            None => message,
        };
        match message.header_type() {
            arrow_ipc::MessageHeader::NONE => Ok(None),
            arrow_ipc::MessageHeader::Schema => {
                if self.schema.is_some() { return Err(invalid("Flight upload contains more than one schema")); }
                self.schema = Some(UploadSchema::decode(&data.data_header, grant)?);
                Ok(None)
            }
            arrow_ipc::MessageHeader::DictionaryBatch => {
                let schema = self.schema.as_ref().ok_or_else(|| invalid("Dictionary arrived before schema"))?;
                let dictionary = message.header_as_dictionary_batch().ok_or_else(|| invalid("Invalid dictionary message"))?;
                let id = dictionary.id();
                let is_delta = dictionary.isDelta();
                let body_charge = if data.data_body.is_empty() {
                    None
                } else {
                    Some(grant.split_off(data.data_body.len()).map_err(status)?)
                };
                drop(charge);
                let incoming = dictionary::decode(
                    dictionary,
                    &schema.schema,
                    &self.dictionaries,
                    data.data_body,
                    body_charge,
                    &message.version(),
                    &self.memory,
                )?;
                drop(codec_workspace);
                drop(normalized);
                drop(data.data_header);
                let owner = if is_delta {
                    let current = self.dictionaries.get(&id).ok_or_else(|| invalid(format!("No existing dictionary for delta dictionary with id '{id}'")))?;
                    dictionary::append(current, &incoming, &self.memory)?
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
                let body_charge = if data.data_body.is_empty() {
                    None
                } else {
                    Some(grant.split_off(data.data_body.len()).map_err(status)?)
                };
                drop(charge);
                let raw_body = Buffer::from(data.data_body);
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
                .map_err(status)?;
                drop(codec_workspace);
                Ok(Some(
                    OwnedBatch::with_funded_columns(
                        funded.as_record_batch().clone(),
                        Arc::new(self.memory.empty_reservation()),
                    )
                    .with_schema_reservation(Arc::clone(&schema.reservation)),
                ))
            }
            _ => Err(invalid("Unexpected Arrow Flight payload")),
        }
    }
}
fn message_batch<'a>(message: &arrow_ipc::Message<'a>) -> Option<arrow_ipc::RecordBatch<'a>> {
    message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch().and_then(|dictionary| dictionary.data()))
}

fn message_bound(
    message: &arrow_ipc::Message<'_>, header_len: usize, body: &[u8], schema: Option<&Schema>,
) -> Result<(usize, Option<arrow_ipc::CompressionType>), Status> {
    if let Some(schema) = message.header_as_schema() { rtdb_format::ipc::validate_decimal_metadata(schema).map_err(status)?; }
    let declared_body = body.get(..usize::try_from(message.bodyLength()).map_err(arrow)?)
        .ok_or_else(|| invalid("Arrow message body is truncated"))?;
    let mut bound = add(8192, mul(header_len, 64)?)?;
    let Some(batch) = message_batch(message) else { return Ok((bound, None)); };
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
        let bytes = message_buffer(declared_body, buffer)?;
        let decoded = if compression.is_some() && !bytes.is_empty() {
            match compressed_length(bytes)? {
                -1 => bytes.len() - 8,
                0 => 0,
                len => {
                    codec = compression;
                    usize::try_from(len).map_err(arrow)?
                }
            }
        } else {
            bytes.len()
        };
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
        let fields = record_fields.into_iter().flat_map(|fields| fields.iter()).map(|field| {
            (flat_layout(field.data_type()).expect("flat schema checked above"), field.size())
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

fn require_buffer(lengths: &mut impl Iterator<Item = Result<usize, Status>>, minimum: usize) -> Result<usize, Status> {
    let length = lengths.next().ok_or_else(|| invalid("Arrow flat batch is missing a buffer"))??;
    if length < minimum { return Err(invalid("Arrow flat buffer is shorter than its layout requires")); }
    Ok(length)
}

fn message_buffer<'a>(body: &'a [u8], buffer: &arrow_ipc::Buffer) -> Result<&'a [u8], Status> {
    let start = usize::try_from(buffer.offset()).map_err(arrow)?;
    let len = usize::try_from(buffer.length()).map_err(arrow)?;
    body.get(start..add(start, len)?).ok_or_else(|| invalid("Arrow buffer exceeds message body"))
}

fn compressed_length(bytes: &[u8]) -> Result<i64, Status> {
    let prefix = bytes.get(..8).ok_or_else(|| invalid("Compressed Arrow buffer has no length"))?;
    Ok(i64::from_le_bytes(prefix.try_into().map_err(arrow)?))
}

fn codec_workspace(codec: arrow_ipc::CompressionType) -> usize {
    match codec {
        arrow_ipc::CompressionType::LZ4_FRAME => 64 << 20,
        arrow_ipc::CompressionType::ZSTD => 1 << 20,
        _ => unreachable!("compression codec checked before reservation"),
    }
}

fn validate_lz4_lengths(message: &arrow_ipc::Message<'_>, body: &[u8]) -> Result<(), Status> {
    use std::io::BufRead;

    let buffers = message_batch(message).and_then(|batch| batch.buffers()).expect("LZ4 buffers checked before reservation");
    for buffer in buffers {
        let bytes = message_buffer(body, buffer)?;
        if bytes.is_empty() { continue; }
        let expected = compressed_length(bytes)?;
        if expected <= 0 { continue; }
        let expected = usize::try_from(expected).map_err(arrow)?;

        // Arrow's LZ4 decoder grows its output before it checks the declared length.
        let mut decoder = lz4_flex::frame::FrameDecoder::new(&bytes[8..]);
        let mut decoded = 0;
        loop {
            let block = decoder.fill_buf().map_err(arrow)?.len();
            if block == 0 { break; }
            decoded = add(decoded, block)?;
            if decoded > expected { break; }
            decoder.consume(block);
        }
        if decoded != expected {
            return Err(invalid("LZ4 data differs from its declared Arrow buffer length"));
        }
    }
    Ok(())
}
pub fn parameter_ipc(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Bytes>, Status> {
    if batch.num_columns() == 0 { return Ok(None); }
    let charge = memory.reserve(add(mul(batch.get_array_memory_size(), 4)?, schema_bound(batch.schema().as_ref())?)?).map_err(status)?;
    let output = rtdb_format::ipc::write_arrow_stream(batch.schema().as_ref(), std::slice::from_ref(batch), IpcWriteOptions::default()).map_err(status)?;
    Ok(Some(retain(output, charge)))
}
pub fn parameter_batch(bytes: &Bytes, memory: &Arc<MemoryBudget>) -> Result<OwnedBatch, Status> {
    let mut position = 0;
    let header = parameter_header(bytes, &mut position)?.ok_or_else(|| invalid("Arrow stream has no schema"))?;
    let schema_admission = rtdb_format::ipc::schema_header_allocation_bound(header).map_err(status)?;
    let mut charge = memory.reserve(schema_admission).map_err(status)?;
    let mut reader = rtdb_format::ipc::ArrowStream::from_bytes(bytes.clone(), None).map_err(status)?;
    let bound = add(schema_admission, parameter_data_bound(bytes, position, &reader.schema())?)?;
    Arc::get_mut(&mut charge).expect("ticket decoding owns its reservation").grow_to(bound).map_err(status)?;
    let batch = reader.next().transpose().map_err(status)?.unwrap_or_else(|| RecordBatch::new_empty(reader.schema()));
    drop(reader);
    let retained = add(rtdb_columnar::shared_allocation_size_with_backing(&batch, bytes).map_err(status)?, schema_bound(batch.schema_ref())?)?;
    let reservation = Arc::get_mut(&mut charge).expect("ticket decoding owns its reservation");
    if retained > reservation.bytes() {
        reservation.grow_to(retained).map_err(status)?;
    } else {
        reservation.shrink_to(retained).map_err(status)?;
    }
    OwnedBatch::with_reservation(batch, charge).map_err(status)
}

pub struct BoundParameters {
    batch: OwnedBatch,
    _schema: Option<Arc<MemoryReservation>>,
    query_types: OnceCell<ParameterTypes>,
}

impl BoundParameters {
    pub fn new(batch: OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>, Status> {
        let schema = memory.reserve(schema_bound(batch.batch().schema_ref())?).map_err(status)?;
        let (batch, schema) = match rtdb_format::ipc::adapt_stream_batch(batch.batch()).map_err(status)? {
            Some(adapted) => (batch.with_retained_buffers(adapted), Some(schema)),
            None if batch.owns_schema() => (batch, None),
            None => (batch, Some(schema)),
        };
        Ok(Arc::new(Self { batch, _schema: schema, query_types: OnceCell::new() }))
    }

    #[cfg(test)]
    pub fn empty(schema: &SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>, Status> {
        let bound = schema_bound(schema)?;
        let scratch = memory.reserve(mul(bound, 2)?).map_err(status)?;
        let batch = RecordBatch::new_empty(Arc::clone(schema));
        let batch = OwnedBatch::new(batch, memory).map_err(status)?;
        let bound = Self::new(batch, memory)?;
        drop(scratch);
        Ok(bound)
    }

    pub fn batch(&self) -> &RecordBatch { self.batch.batch() }

    pub fn owned_batch(&self) -> &OwnedBatch { &self.batch }

    pub async fn query_types(&self, memory: &Arc<MemoryBudget>) -> Result<&[LogicalType], Status> {
        let types = self.query_types.get_or_try_init(|| async {
            let mut types = ParameterTypes::from_batch(self.batch(), memory).map_err(status)?;
            types.compact().map_err(status)?;
            Ok::<_, Status>(types)
        }).await?;
        Ok(types.as_slice())
    }

    #[cfg(test)]
    async fn validated_query_types(&self, memory: &Arc<MemoryBudget>) -> Result<&[LogicalType], Status> {
        let types = self.query_types(memory).await?;
        validate_argument_columns(self.batch(), types, memory).map_err(status)?;
        Ok(types)
    }

    #[cfg(test)]
    fn first_query_row(&self, types: &[LogicalType], memory: &Arc<MemoryBudget>) -> Result<(Vec<Value>, Arc<MemoryReservation>), Status> {
        rtdb_columnar::query_arguments::first_query_row(self.batch(), types, memory).map_err(status)
    }

    pub fn admit_arguments<T>(
        &self,
        memory: &Arc<MemoryBudget>,
        bind: impl FnOnce(OwnedBatch, &Arc<MemoryBudget>) -> rtdb_value::error::Result<T>,
        types: impl FnOnce(&T) -> &[LogicalType],
    ) -> Result<T, Status> {
        admit_arguments(&self.batch, memory, bind, types)
    }
}
fn parameter_data_bound(bytes: &[u8], mut position: usize, schema: &Schema) -> Result<usize, Status> {
    let mut bound = 0;
    let mut first_record = true;
    while let Some(header) = parameter_header(bytes, &mut position)? {
        let message = arrow_ipc::root_as_message(header).map_err(arrow)?;
        let body_end = add(position, usize::try_from(message.bodyLength()).map_err(arrow)?)?;
        let body = bytes.get(position..body_end).ok_or_else(|| invalid("Truncated parameter body"))?;
        let flat_schema = (first_record && message.version() == arrow_ipc::MetadataVersion::V5).then_some(schema);
        if message.header_type() == arrow_ipc::MessageHeader::RecordBatch {
            first_record = false;
        }
        let (decode_bound, codec) = match message_bound(&message, header.len(), body, flat_schema) {
            // The stream reader repairs unknown null counts and accepts unused buffer descriptors.
            Err(_) if flat_schema.is_some() => message_bound(&message, header.len(), body, None)?,
            estimate => estimate?,
        };
        bound = add(bound, add(decode_bound, codec.map_or(0, codec_workspace))?)?;
        position = body_end;
    }
    Ok(bound)
}

fn parameter_header<'a>(bytes: &'a [u8], position: &mut usize) -> Result<Option<&'a [u8]>, Status> {
    fn read_length(bytes: &[u8], position: &mut usize) -> Result<i32, Status> {
        let end = add(*position, 4)?;
        let length = bytes.get(*position..end).ok_or_else(|| invalid("Truncated parameter IPC"))?;
        *position = end;
        Ok(i32::from_le_bytes(length.try_into().map_err(arrow)?))
    }

    if *position == bytes.len() { return Ok(None); }
    let mut length = read_length(bytes, position)?;
    if length == -1 { length = read_length(bytes, position)?; }
    if length == 0 { return Ok(None); }
    let end = add(*position, usize::try_from(length).map_err(arrow)?)?;
    let header = bytes.get(*position..end).ok_or_else(|| invalid("Truncated parameter schema"))?;
    *position = end;
    Ok(Some(header))
}

fn admit_arguments<T>(
    batch: &OwnedBatch,
    memory: &Arc<MemoryBudget>,
    bind: impl FnOnce(OwnedBatch, &Arc<MemoryBudget>) -> rtdb_value::error::Result<T>,
    types: impl FnOnce(&T) -> &[LogicalType],
) -> Result<T, Status> {
    let record = batch.batch();
    let _check = memory.reserve(schema_bound(record.schema_ref())?).map_err(status)?;
    let arguments = bind(batch.clone(), memory).map_err(status)?;
    validate_argument_columns(record, types(&arguments), memory).map_err(status)?;
    Ok(arguments)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use rtdb_columnar::{from_field, read_value};
    use rtdb_value::value::Value;
    use rtdb_tx::SqlArguments;
    use arrow_schema::Field;

    fn arguments(batch: &OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<SqlArguments, Status> {
        admit_arguments(batch, memory, SqlArguments::from_arrow, SqlArguments::types)
    }

    #[test]
    fn flight_results_send_declared_dictionary_ids_for_each_batch() {
        use arrow_array::{StructArray, builder::StringDictionaryBuilder, types::Int32Type};

        fn dictionary(text: &str) -> ArrayRef {
            let mut values = StringDictionaryBuilder::<Int32Type>::new();
            values.append(text).unwrap();
            Arc::new(values.finish())
        }

        let make_batch = |nested: &str, top: &str| {
            let nested = dictionary(nested);
            let field = Arc::new(Field::new("value", nested.data_type().clone(), false));
            let record = Arc::new(StructArray::from(vec![(field, nested)])) as ArrayRef;
            RecordBatch::try_from_iter([("record", record), ("top", dictionary(top))]).unwrap()
        };
        let first = make_batch("inside", "outside");
        let next = make_batch("new inside", "new outside");
        let memory = MemoryBudget::new(1 << 20);
        let mut encoder = Encoder::new(first.schema_ref(), &memory).unwrap();
        let mut decoder = Decoder::new(Arc::clone(&memory));
        assert!(decoder.decode(schema_data(first.schema_ref(), &memory).unwrap()).unwrap().is_none());

        for batch in [&first, &next, &next] {
            let mut frames = encoder.batch(batch, &memory).unwrap().into_iter();
            for id in [0, 1] {
                let data = frames.next().unwrap();
                let header = arrow_ipc::root_as_message(&data.data_header).unwrap();
                assert_eq!(header.header_as_dictionary_batch().unwrap().id(), id);
                assert!(decoder.decode(data).unwrap().is_none());
            }
            assert_eq!(decoder.decode(frames.next().unwrap()).unwrap().unwrap().batch(), batch);
            assert!(frames.next().is_none());
        }
        drop(decoder);
        drop(encoder);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn flight_upload_retains_record_and_dictionary_bodies() {
        use arrow_array::builder::StringDictionaryBuilder;
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int32Type;

        let mut strings = StringDictionaryBuilder::<Int32Type>::new();
        strings.append("one").unwrap();
        strings.append("two").unwrap();
        let batch = RecordBatch::try_from_iter([("label", Arc::new(strings.finish()) as ArrayRef)]).unwrap();
        let upload = MemoryBudget::new(1 << 20);
        let response = MemoryBudget::new(1 << 20);
        let mut tracker = DictionaryTracker::new(false);
        let options = IpcWriteOptions::default();
        let encoder = IpcDataGenerator::default();
        let schema = encoder.schema_to_bytes_with_dictionary_tracker(batch.schema_ref(), &mut tracker, &options);
        let mut decoder = Decoder::new(Arc::clone(&response));
        assert!(decoder.decode(schema.into()).unwrap().is_none());
        let (dictionaries, record) = encoder.encode(&batch, &mut tracker, &options, &mut CompressionContext::default()).unwrap();
        let mut frames = dictionaries.into_iter().chain(std::iter::once(record)).map(|encoded| {
            let mut data: FlightData = encoded.into();
            let charge = upload.reserve(data.data_body.len()).unwrap();
            data.data_body = retain(data.data_body, charge);
            data
        });
        let dictionary = frames.next().unwrap();
        let dictionary_body = dictionary.data_body.as_ptr_range();
        assert!(decoder.decode(dictionary).unwrap().is_none());
        let record = frames.next().unwrap();
        let record_body = record.data_body.as_ptr_range();
        let decoded = decoder.decode(record).unwrap().unwrap();
        drop(decoder);

        let retained = decoded.batch().column(0).clone();
        drop(decoded);
        let array = retained.as_dictionary::<Int32Type>();
        assert!(record_body.contains(&array.keys().values().as_ptr().cast()));
        assert!(dictionary_body.contains(&array.values().as_string::<i32>().value_data().as_ptr()));
        assert_eq!(retained.as_ref(), batch.column(0).as_ref());
        assert!(response.used_bytes() > 0);
        drop(retained);
        assert_eq!(upload.used_bytes(), 0);
        assert_eq!(response.used_bytes(), 0);
    }

    #[test]
    fn flight_upload_recovers_unknown_null_counts_without_copying_arrow_bodies() {
        use arrow_array::{DictionaryArray, Int32Array, StringArray, types::Int32Type};

        fn with_unknown_null_count(mut frame: FlightData) -> FlightData {
            let mut header = frame.data_header.to_vec();
            let message = arrow_ipc::root_as_message(&header).unwrap();
            let node = message_batch(&message).unwrap().nodes().unwrap().get(0);
            let offset = node.0.as_ptr() as usize - header.as_ptr() as usize + 8;
            header[offset..offset + 8].copy_from_slice(&(-1_i64).to_le_bytes());
            frame.data_header = header.into();
            frame
        }

        let dictionary = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), Some(1), None]),
            Arc::new(StringArray::from(vec![Some("known"), None])),
        ).unwrap();
        let columns: [ArrayRef; 3] = [
            Arc::new(Int64Array::from(vec![Some(7), None])),
            Arc::new(Int64Array::from(vec![7, 8])),
            Arc::new(dictionary),
        ];
        for column in columns {
            let memory = MemoryBudget::new(1 << 20);
            let batch = RecordBatch::try_from_iter([("arg", column)]).unwrap();
            let options = IpcWriteOptions::default();
            let generator = IpcDataGenerator::default();
            let mut tracker = DictionaryTracker::new(false);
            let schema = generator.schema_to_bytes_with_dictionary_tracker(batch.schema_ref(), &mut tracker, &options);
            let (dictionaries, record) = generator.encode(&batch, &mut tracker, &options, &mut CompressionContext::default()).unwrap();
            let mut decoder = Decoder::new(Arc::clone(&memory));
            assert!(decoder.decode(schema.into()).unwrap().is_none());
            let mut dictionary_body = None;
            for message in dictionaries {
                let frame = with_unknown_null_count(message.into());
                dictionary_body = Some(frame.data_body.as_ptr_range());
                assert!(decoder.decode(frame).unwrap().is_none());
            }
            let frame = with_unknown_null_count(record.into());
            let record_body = frame.data_body.as_ptr_range();
            let decoded = decoder.decode(frame).unwrap().unwrap();
            assert_eq!(decoded.batch(), &batch);
            let array = decoded.batch().column(0).to_data();
            assert!(record_body.contains(&array.buffers()[0].as_ptr()));
            if let Some(body) = dictionary_body {
                assert!(body.contains(&array.child_data()[0].buffers()[1].as_ptr()));
            }
            drop((array, decoded, decoder));
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn argument_rows_are_each_cell_read_under_its_columns_field() {
        let memory = MemoryBudget::new(1 << 22);
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true), Field::new("s", DataType::Utf8, false),
            Field::new("t", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), true)]));
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![Some(1), None])), Arc::new(arrow_array::StringArray::from(vec!["a", "b"])),
            Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![None, Some(5)]).with_timezone("UTC"))];
        let batch = OwnedBatch::new(RecordBatch::try_new(Arc::clone(&schema), columns).unwrap(), &memory).unwrap();
        let arguments = arguments(&batch, &memory).unwrap();
        let expected: Vec<Vec<Value>> = (0..2).map(|row| (0..3).map(|column| read_value(schema.field(column), batch.batch().column(column).as_ref(), row).unwrap()).collect()).collect();
        assert_eq!(arguments.rows().map(|row| row.unwrap().to_vec()).collect::<Vec<_>>(), expected);
    }
    #[test]
    fn declared_flight_schema_keeps_nonnullable_timestamp_with_conformed_null_buffers() {
        let memory = MemoryBudget::new(1 << 22);
        let target = Schema::new(vec![Field::new("v", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), false)]);
        let source = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("v", DataType::Null, true)])), vec![Arc::new(arrow_array::NullArray::new(1))]).unwrap();
        let page = rtdb_columnar::conform_batch(OwnedBatch::new(source, &memory).unwrap(), &target, &memory).unwrap();
        let header = schema_data(&target, &memory).unwrap();
        let message = arrow_ipc::root_as_message(&header.data_header).unwrap();
        assert!(!message.header_as_schema().unwrap().fields().unwrap().get(0).nullable());
        let mut encoder = Encoder::new(&target, &memory).unwrap();
        assert!(encoder.batch(page.batch(), &memory).is_err());
        let data = encoder.declared_batch(&page, &memory).unwrap();
        let message = arrow_ipc::root_as_message(&data[0].data_header).unwrap();
        let record = message.header_as_record_batch().unwrap();
        assert_eq!(record.length(), 1);
        assert_eq!(record.nodes().unwrap().get(0).null_count(), 1);
        assert_eq!(record.buffers().unwrap().len(), 2);
        drop(page); drop(data); drop(header); drop(encoder);
        assert_eq!(memory.used_bytes(), 0);
    }
    #[test]
    fn streaming_arrow_buffers_remain_charged_after_encoder_and_batch_drop() {
        let memory = MemoryBudget::new(1 << 20); let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![Some(42), None]))]).unwrap();
        let mut encoder = Encoder::new(&schema, &memory).unwrap(); let data = encoder.batch(&batch, &memory).unwrap(); drop(batch); drop(encoder); assert!(memory.used_bytes() > 0);
        let mut decoder = Decoder::new(memory.clone()); decoder.decode(schema_data(&schema, &memory).unwrap()).unwrap(); let batch = decoder.decode(data.into_iter().next().unwrap()).unwrap().unwrap();
        let cloned = batch.batch().column(0).clone(); drop(batch); drop(decoder); assert!(memory.used_bytes() > 0); assert_eq!(cloned.as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);
        drop(cloned); assert_eq!(memory.used_bytes(), 0);
    }
    #[test]
    fn empty_parameter_columns_and_empty_parameter_rows_remain_distinct() {
        let memory = MemoryBudget::new(1 << 20); assert!(parameter_ipc(&RecordBatch::new_empty(Arc::new(Schema::empty())), &memory).unwrap().is_none());
        let schema = Arc::new(Schema::new(vec![Field::new("arbitrary-name", DataType::Int64, true)]));
        let bytes = parameter_ipc(&RecordBatch::new_empty(schema), &memory).unwrap().unwrap(); let batch = parameter_batch(&bytes, &memory).unwrap(); let args = arguments(&batch, &memory).unwrap();
        assert_eq!(args.row_count(), 0); assert_eq!(args.types().len(), 1);
    }

    #[test]
    fn schema_only_parameter_bindings_keep_the_typed_empty_batch_charged() {
        let memory = MemoryBudget::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("arg", DataType::Int64, false)]));

        let bound = BoundParameters::empty(&schema, &memory).unwrap();
        let args = bound.admit_arguments(&memory, SqlArguments::from_arrow, SqlArguments::types).unwrap();
        drop(bound);

        assert!(memory.used_bytes() > 0);
        assert_eq!(args.types(), &[LogicalType::Scalar(rtdb_value::logical::ScalarType::I64)]);
        assert_eq!(args.row_count(), 0);
        drop(args);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn parameter_type_projection_admits_and_releases_metadata_for_empty_batches() {
        let child_names = (0..16).map(|index| format!("field_{}_{index}", "x".repeat(512))).collect::<Vec<_>>();
        let children = child_names.iter().map(|name| Field::new(name.as_str(), DataType::Int64, false)).collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(vec![Field::new("arg", DataType::Struct(children.into()), false)]));
        let expected = LogicalType::Struct(child_names.iter().map(|name| (name.clone(), LogicalType::Scalar(rtdb_value::logical::ScalarType::I64))).collect());
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let bound = schema_bound(&schema).unwrap();

        let batch_memory = MemoryBudget::new(1 << 24);
        let owned = OwnedBatch::new(batch.clone(), &batch_memory).unwrap();
        let short = MemoryBudget::new(bound - 1);
        for error in [
            ParameterTypes::from_batch(&batch, &short).map_err(status).err().unwrap(),
            arguments(&owned, &short).err().unwrap(),
        ] {
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            let bytes = error.metadata().get_bin("xtdb-anomaly-bin").unwrap().to_bytes().unwrap();
            let anomaly: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(anomaly["code"], "rtdb/memory-budget-exceeded");
        }
        assert_eq!(short.peak_bytes(), 0);

        let memory = MemoryBudget::new(bound);
        let types = ParameterTypes::from_batch(&batch, &memory).unwrap();
        assert_eq!(types.as_slice(), std::slice::from_ref(&expected));
        assert_eq!(memory.used_bytes(), bound);
        drop(types);
        assert_eq!(memory.used_bytes(), 0);

        let encoded = MemoryBudget::new(1 << 24);
        let bytes = parameter_ipc(&batch, &encoded).unwrap().unwrap();
        let decoded = MemoryBudget::new(1 << 24);
        let round_trip = parameter_batch(&bytes, &decoded).unwrap();
        let decoded_bound = schema_bound(round_trip.batch().schema_ref()).unwrap();
        let types = ParameterTypes::from_batch(round_trip.batch(), &decoded).unwrap();
        drop(round_trip);
        drop(bytes);
        assert_eq!(encoded.used_bytes(), 0);
        assert_eq!(types.as_slice(), std::slice::from_ref(&expected));
        assert_eq!(decoded.used_bytes(), decoded_bound);
        drop(types);
        assert_eq!(decoded.used_bytes(), 0);

        let memory = MemoryBudget::new(1 << 24);
        let args = arguments(&owned, &memory).unwrap();
        drop(owned);
        drop(batch);
        assert_eq!(args.types(), std::slice::from_ref(&expected));
        assert_eq!(args.row_count(), 0);
        assert!(batch_memory.used_bytes() > 0);
        assert_eq!(memory.peak_bytes(), bound + memory.used_bytes());
        drop(args);
        assert_eq!(batch_memory.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn bound_arguments_retain_arrow_and_admit_rows_only_when_read() {
        let memory = MemoryBudget::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("client-name", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![None, Some(17)]))]).unwrap();
        let bound = BoundParameters::new(OwnedBatch::new(batch, &memory).unwrap(), &memory).unwrap();
        let restore = bound.admit_arguments(&memory, SqlArguments::from_arrow, SqlArguments::types).unwrap();
        drop(bound);
        let obstruction = memory.reserve(memory.limit_bytes() - memory.used_bytes()).unwrap();

        let error = restore.rows().next().unwrap().err().unwrap();
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");

        drop(obstruction);
        assert_eq!(restore.rows().map(|row| row.unwrap().to_vec()).collect::<Vec<_>>(), [vec![Value::Null], vec![Value::I64(17)]]);
        drop(restore);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn ticket_arguments_reject_an_unreadable_value_after_the_first_row() {
        let memory = MemoryBudget::new(1 << 20);
        let field = rtdb_columnar::to_field("arg", &LogicalType::Scalar(rtdb_value::logical::ScalarType::Uri)).unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(arrow_array::StringArray::from(vec!["https://xtdb.com", "bad uri"]))],
        ).unwrap();
        let bytes = parameter_ipc(&batch, &memory).unwrap().unwrap();
        let bound = BoundParameters::new(parameter_batch(&bytes, &memory).unwrap(), &memory).unwrap();

        assert!(bound.query_types(&memory).await.is_ok());
        let error = bound.validated_query_types(&memory).await.unwrap_err();

        let bytes = error.metadata().get_bin("xtdb-anomaly-bin").unwrap().to_bytes().unwrap();
        let anomaly: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(anomaly["code"], "xtdb/invalid-uri");
    }

    #[tokio::test]
    async fn query_types_retry_after_memory_pressure_and_stay_with_the_bound_rows() {
        let memory = MemoryBudget::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("arg", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![None, Some(17)]))]).unwrap();
        let bound = BoundParameters::new(OwnedBatch::new(batch, &memory).unwrap(), &memory).unwrap();

        let obstruction = memory.reserve(memory.available_bytes()).unwrap();
        assert!(bound.query_types(&memory).await.is_err());
        drop(obstruction);

        let types = bound.query_types(&memory).await.unwrap();
        assert_eq!(types, &[LogicalType::Scalar(rtdb_value::logical::ScalarType::I64).maybe()]);
        let obstruction = memory.reserve(memory.available_bytes()).unwrap();
        assert_eq!(bound.validated_query_types(&memory).await.unwrap(), types);
        drop(obstruction);

        let (row, row_charge) = bound.first_query_row(types, &memory).unwrap();
        assert_eq!(row, [Value::Null]);
        drop(row);
        drop(row_charge);
        drop(bound);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn ticket_arguments_reuse_and_charge_the_ipc_backing() {
        let encoded = MemoryBudget::new(1 << 22);
        let schema = Arc::new(Schema::new(vec![Field::new("arg", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![42; 2048]))]).unwrap();
        let encoded_bytes = parameter_ipc(&batch, &encoded).unwrap().unwrap();
        let bytes = Bytes::copy_from_slice(&encoded_bytes);
        drop(encoded_bytes);
        let input = bytes.as_ptr_range();
        let memory = MemoryBudget::new(512 << 10);
        let decoded = parameter_batch(&bytes, &memory).unwrap();
        let decode_peak = memory.peak_bytes();

        let column = Arc::clone(decoded.batch().column(0));
        let values = column.as_any().downcast_ref::<Int64Array>().unwrap().values();
        assert!(values.as_ptr().cast::<u8>() >= input.start);
        assert!(values.as_ptr_range().end.cast::<u8>() <= input.end);
        assert!(memory.used_bytes() >= bytes.len());

        let args = arguments(&decoded, &memory).unwrap();
        drop(bytes);
        drop(decoded);
        assert_eq!(args.row_count(), 2048);
        assert_eq!(&*args.rows().next().unwrap().unwrap(), &[Value::I64(42)]);
        assert!(memory.used_bytes() < decode_peak);
        drop(args);
        assert_eq!(values[2047], 42);
        assert!(memory.used_bytes() > 0);
        drop(column);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn ticket_arguments_accept_legacy_unknown_null_counts_in_flat_columns() {
        let memory = MemoryBudget::new(1 << 20);
        let batch = RecordBatch::try_from_iter([
            ("arg", Arc::new(Int64Array::from(vec![Some(42), None])) as ArrayRef),
        ]).unwrap();
        let mut bytes = parameter_ipc(&batch, &memory).unwrap().unwrap().to_vec();
        let mut position = 0;
        parameter_header(&bytes, &mut position).unwrap().unwrap();
        let header = parameter_header(&bytes, &mut position).unwrap().unwrap();
        let message = arrow_ipc::root_as_message(header).unwrap();
        let nodes = message.header_as_record_batch().unwrap().nodes().unwrap();
        let offset = nodes.get(0).0.as_ptr() as usize - bytes.as_ptr() as usize + 8;
        bytes[offset..offset + 8].copy_from_slice(&(-1_i64).to_le_bytes());

        let decoded = parameter_batch(&bytes.into(), &memory).unwrap();

        assert_eq!(decoded.batch(), &batch);
    }

    #[test]
    fn decoded_parameter_buffers_charge_the_shared_ipc_body_once() {
        let memory = MemoryBudget::new(1 << 28);
        let fields = (0..32).map(|column| Field::new(format!("col_{column}"), DataType::Int64, false)).collect::<Vec<_>>();
        let columns = (0..32).map(|_| {
            Arc::new(Int64Array::from((0..128_i64).collect::<Vec<_>>())) as ArrayRef
        }).collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let mut encoder = Encoder::new(&schema, &memory).unwrap();
        let data = encoder.batch(&batch, &memory).unwrap().pop().unwrap();
        let body = data.data_body.len();
        let mut decoder = Decoder::new(Arc::clone(&memory));
        decoder.decode(schema_data(&schema, &memory).unwrap()).unwrap();
        let decoded = decoder.decode(data).unwrap().unwrap();

        assert!(decoded.reservation().bytes() < body * 3);
        assert_eq!(decoded.batch(), &batch);
    }

    #[test]
    fn flight_upload_admits_flat_int64_columns_under_an_eight_mib_budget() {
        let batch = RecordBatch::try_from_iter([
            ("a", Arc::new(Int64Array::from(vec![42; 65_536])) as ArrayRef),
            ("b", Arc::new(Int64Array::from(vec![43; 65_536])) as ArrayRef),
        ]).unwrap();
        let encoding = MemoryBudget::new(16 << 20);
        let mut encoder = Encoder::new(batch.schema_ref(), &encoding).unwrap();
        let data = encoder.batch(&batch, &encoding).unwrap().pop().unwrap();
        let mut decoder = Decoder::new(MemoryBudget::new(8 << 20));
        decoder.decode(schema_data(batch.schema_ref(), &encoding).unwrap()).unwrap();

        let decoded = decoder.decode(data).unwrap().unwrap();

        assert_eq!(decoded.batch(), &batch);
    }

    #[test]
    fn flight_admits_flat_dictionary_keys_in_uploads_and_tickets() {
        use arrow_array::{DictionaryArray, Int32Array, StringArray, types::Int32Type};

        let keys = Int32Array::from_iter((0..65_536).map(|row| (row % 17 != 0).then_some(row % 2)));
        let values = Arc::new(StringArray::from(vec!["left", "right"]));
        let dictionary = DictionaryArray::<Int32Type>::try_new(keys, values).unwrap();
        let batch = RecordBatch::try_from_iter([("value", Arc::new(dictionary) as ArrayRef)]).unwrap();
        let encoding = MemoryBudget::new(8 << 20);
        let memory = MemoryBudget::new(2 << 20);
        let mut encoder = Encoder::new(batch.schema_ref(), &encoding).unwrap();
        let mut decoder = Decoder::new(Arc::clone(&memory));
        decoder.decode(schema_data(batch.schema_ref(), &encoding).unwrap()).unwrap();

        let mut frames = encoder.batch(&batch, &encoding).unwrap().into_iter();
        assert!(decoder.decode(frames.next().unwrap()).unwrap().is_none());
        let decoded = decoder.decode(frames.next().unwrap()).unwrap().unwrap();
        assert_eq!(decoded.batch(), &batch);
        assert!(frames.next().is_none());
        drop(decoded);
        drop(decoder);
        assert_eq!(memory.used_bytes(), 0);

        let ticket = parameter_ipc(&batch, &encoding).unwrap().unwrap();
        assert_eq!(parameter_batch(&ticket, &memory).unwrap().batch(), &batch);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn flight_admits_flat_dictionary_values_in_uploads_and_tickets() {
        use arrow_array::{Array, DictionaryArray, Int32Array, StructArray, types::Int32Type};

        let values = Int64Array::from_iter((0..32_768).map(|row| (row % 17 != 0).then_some(i64::from(row))));
        let keys = Int32Array::from(vec![Some(32_767), Some(17), None, Some(1)]);
        let dictionary = Arc::new(DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values)).unwrap());
        let field = Arc::new(Field::new("value", dictionary.data_type().clone(), true));
        let record = Arc::new(StructArray::from(vec![(field, dictionary as ArrayRef)]));
        let batch = RecordBatch::try_from_iter([("record", record as ArrayRef)]).unwrap();
        let encoding = MemoryBudget::new(8 << 20);
        let memory = MemoryBudget::new(2 << 20);
        let mut encoder = Encoder::new(batch.schema_ref(), &encoding).unwrap();
        let mut decoder = Decoder::new(Arc::clone(&memory));
        decoder.decode(schema_data(batch.schema_ref(), &encoding).unwrap()).unwrap();

        let mut frames = encoder.batch(&batch, &encoding).unwrap().into_iter();
        assert!(decoder.decode(frames.next().unwrap()).unwrap().is_none());
        assert_eq!(decoder.decode(frames.next().unwrap()).unwrap().unwrap().batch(), &batch);
        assert!(frames.next().is_none());
        drop(decoder);
        assert_eq!(memory.used_bytes(), 0);

        let ticket = parameter_ipc(&batch, &encoding).unwrap().unwrap();
        assert_eq!(parameter_batch(&ticket, &memory).unwrap().batch(), &batch);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn flight_upload_admits_bufferless_batches_without_row_sized_reservations() {
        use arrow_array::{NullArray, RecordBatchOptions};

        let rows = 65_536;
        let empty = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()), Vec::new(), &RecordBatchOptions::new().with_row_count(Some(rows)),
        ).unwrap();
        let nulls = RecordBatch::try_from_iter_with_nullable([
            ("value", Arc::new(NullArray::new(rows)) as ArrayRef, true),
        ]).unwrap();
        let encoding = MemoryBudget::new(1 << 20);
        for batch in [&empty, &nulls] {
            let memory = MemoryBudget::new(64 << 10);
            let mut encoder = Encoder::new(batch.schema_ref(), &encoding).unwrap();
            let data = encoder.batch(batch, &encoding).unwrap().pop().unwrap();
            assert!(data.data_body.is_empty());
            let mut decoder = Decoder::new(Arc::clone(&memory));
            decoder.decode(schema_data(batch.schema_ref(), &encoding).unwrap()).unwrap();

            let decoded = decoder.decode(data).unwrap().unwrap();

            assert_eq!(decoded.batch(), batch);
            assert_eq!(decoded.batch().num_rows(), rows);
        }
        let bytes = parameter_ipc(&nulls, &encoding).unwrap().unwrap();
        let memory = MemoryBudget::new(64 << 10);
        assert_eq!(parameter_batch(&bytes, &memory).unwrap().batch(), &nulls);
    }

    #[test]
    fn flight_admits_zero_width_fixed_binary_in_uploads_and_tickets() {
        use arrow_array::FixedSizeBinaryArray;
        use arrow_buffer::NullBuffer;

        let rows = 65_536;
        let present = FixedSizeBinaryArray::new(0, Buffer::default(), Some(NullBuffer::new_valid(rows)));
        let validity = NullBuffer::from((0..rows).map(|row| row % 5 != 0).collect::<Vec<_>>());
        let nullable = FixedSizeBinaryArray::new(0, Buffer::default(), Some(validity));
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("present", Arc::new(present) as ArrayRef, false),
            ("nullable", Arc::new(nullable) as ArrayRef, true),
        ]).unwrap();
        let encoding = MemoryBudget::new(1 << 20);
        let memory = MemoryBudget::new(256 << 10);
        let mut encoder = Encoder::new(batch.schema_ref(), &encoding).unwrap();
        let mut decoder = Decoder::new(Arc::clone(&memory));
        decoder.decode(schema_data(batch.schema_ref(), &encoding).unwrap()).unwrap();
        let data = encoder.batch(&batch, &encoding).unwrap().pop().unwrap();

        assert_eq!(decoder.decode(data).unwrap().unwrap().batch(), &batch);
        drop(decoder);
        assert_eq!(memory.used_bytes(), 0);

        let ticket = parameter_ipc(&batch, &encoding).unwrap().unwrap();
        assert_eq!(parameter_batch(&ticket, &memory).unwrap().batch(), &batch);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn flight_upload_rejects_a_flat_value_buffer_shorter_than_the_declared_width() {
        let batch = RecordBatch::try_from_iter([
            ("value", Arc::new(arrow_array::Int8Array::from(vec![42; 64])) as ArrayRef),
        ]).unwrap();
        let schema = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
        let memory = MemoryBudget::new(1 << 20);
        let mut encoder = Encoder::new(batch.schema_ref(), &memory).unwrap();
        let data = encoder.batch(&batch, &memory).unwrap().pop().unwrap();
        let mut decoder = Decoder::new(Arc::clone(&memory));
        decoder.decode(schema_data(&schema, &memory).unwrap()).unwrap();
        let peak = memory.peak_bytes();

        let error = decoder.decode(data).err().unwrap();

        assert_eq!(error.message(), "Arrow flat buffer is shorter than its layout requires");
        assert_eq!(memory.peak_bytes(), peak);
    }

    #[test]
    fn flight_upload_charges_nested_logical_rows_before_decoding() {
        let items = Arc::new(Int64Array::from(vec![42; 4096])) as ArrayRef;
        let nested = arrow_array::StructArray::from(vec![(Arc::new(Field::new("item", DataType::Int64, false)), items)]);
        let batch = RecordBatch::try_from_iter([("value", Arc::new(nested) as ArrayRef)]).unwrap();
        let encoding = MemoryBudget::new(1 << 20);
        let mut encoder = Encoder::new(batch.schema_ref(), &encoding).unwrap();
        let data = encoder.batch(&batch, &encoding).unwrap().pop().unwrap();
        let mut decoder = Decoder::new(MemoryBudget::new(1 << 20));
        decoder.decode(schema_data(batch.schema_ref(), &encoding).unwrap()).unwrap();

        let error = decoder.decode(data).err().unwrap();

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        let bytes = error.metadata().get_bin("xtdb-anomaly-bin").unwrap().to_bytes().unwrap();
        let anomaly: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(anomaly["code"], "rtdb/memory-budget-exceeded");
    }

    #[test]
    fn flight_upload_accepts_lz4_and_rejects_an_understated_lz4_value_length() {
        use arrow_ipc::CompressionType;

        let text = "x".repeat(4096);
        let batch = RecordBatch::try_from_iter([
            ("value", Arc::new(arrow_array::StringArray::from(vec![text.as_str()])) as ArrayRef),
        ]).unwrap();
        let options = IpcWriteOptions::default().try_with_compression(Some(CompressionType::LZ4_FRAME)).unwrap();
        let mut tracker = DictionaryTracker::new(false);
        let (dictionaries, record) = IpcDataGenerator::default().encode(
            &batch, &mut tracker, &options, &mut CompressionContext::default(),
        ).unwrap();
        assert!(dictionaries.is_empty());
        let data: FlightData = record.into();
        let memory = MemoryBudget::new(128 << 20);
        let mut decoder = Decoder::new(Arc::clone(&memory));
        decoder.decode(schema_data(batch.schema_ref(), &memory).unwrap()).unwrap();
        assert_eq!(decoder.decode(data.clone()).unwrap().unwrap().batch(), &batch);

        let message = arrow_ipc::root_as_message(&data.data_header).unwrap();
        let values = message.header_as_record_batch().unwrap().buffers().unwrap().get(2);
        let offset = values.offset() as usize;
        let mut body = data.data_body.to_vec();
        assert_eq!(compressed_length(&body[offset..]).unwrap(), 4096);
        body[offset..offset + 8].copy_from_slice(&8_i64.to_le_bytes());
        let error = decoder.decode(FlightData { data_body: body.into(), ..data }).err().unwrap();

        assert_eq!(error.message(), "LZ4 data differs from its declared Arrow buffer length");
    }

    #[test]
    fn nested_union_parameter_metadata_matches_ticket_decoding_without_copying_cells() {
        use arrow_array::{Array, NullArray, UnionArray, cast::AsArray, types::Int64Type};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::UnionFields;

        let memory = MemoryBudget::new(1 << 22);
        let legs = UnionFields::try_new([0, 1], [
            Arc::new(Field::new("bottom", DataType::Null, false)),
            Arc::new(Field::new("i64", DataType::Int64, false)),
        ]).unwrap();
        let union = UnionArray::try_new(legs, ScalarBuffer::from(vec![1_i8]), Some(ScalarBuffer::from(vec![0_i32])), vec![
            Arc::new(NullArray::new(0)),
            Arc::new(Int64Array::from(vec![100])),
        ]).unwrap();
        let child = Arc::new(Field::new("value", union.data_type().clone(), false));
        let record = rtdb_columnar::build_struct_array(vec![child].into(), &[Arc::new(union)], 1, None).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("arg", record.data_type().clone(), false)]));
        let batch = RecordBatch::try_new(schema, vec![record]).unwrap();
        let pointer = |batch: &RecordBatch| batch.column(0).as_struct().column(0).as_union().child(1)
            .as_primitive::<Int64Type>().values().as_ptr();
        let address = pointer(&batch);
        let bytes = parameter_ipc(&batch, &memory).unwrap().unwrap();
        let decoded = parameter_batch(&bytes, &memory).unwrap();

        let retained = BoundParameters::new(OwnedBatch::new(batch, &memory).unwrap(), &memory).unwrap();

        assert_eq!(retained.batch().schema_ref(), decoded.batch().schema_ref());
        assert_eq!(pointer(retained.batch()), address);
    }

    #[test]
    fn unsupported_parameter_type_releases_the_projection_charge() {
        let schema = Arc::new(Schema::new(vec![Field::new("arg", DataType::LargeUtf8, true)]));
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let bound = schema_bound(&schema).unwrap();
        let memory = MemoryBudget::new(bound);
        let error = ParameterTypes::from_batch(&batch, &memory).map_err(status).err().unwrap();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert_eq!(memory.peak_bytes(), bound);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn truncated_parameter_stream_cannot_allocate_from_untrusted_body_length() {
        let memory = MemoryBudget::new(1 << 20); let before = memory.used_bytes();
        assert!(parameter_batch(&Bytes::from_static(&[255,255,255,255,127,255,255,127]), &memory).is_err()); assert_eq!(memory.used_bytes(), before);
    }
    #[test]
    fn flight_schema_batches_and_parameters_preserve_signed_decimal_parameters() {
        for (precision, scale) in [(3, i32::MIN), (3, -129), (3, 128), (3, i32::MAX), (i32::MIN, 0), (-1, i32::MIN), (0, i32::MAX), (256, 1), (i32::MAX, i32::MAX)] {
            let memory = MemoryBudget::new(16 * 1024 * 1024);
            let ty = rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Decimal { precision, scale, bit_width: 128 });
            let value = Value::Decimal(rtdb_value::decimal_text::DecimalValue::new((-123i128).to_be_bytes().to_vec(), precision, scale, 128).unwrap());
            let schema = Arc::new(Schema::new(vec![rtdb_columnar::to_field("value", &ty).unwrap()]));
            let batch = RecordBatch::try_new(schema.clone(), vec![rtdb_columnar::copy_array(&ty, std::slice::from_ref(&value)).unwrap()]).unwrap();
            let header = schema_data(&schema, &memory).unwrap();
            let message = arrow_ipc::root_as_message(&header.data_header).unwrap();
            let field = message.header_as_schema().unwrap().fields().unwrap().get(0);
            assert_eq!(field.type_as_decimal().unwrap().scale(), scale);
            assert_eq!(field.type_as_decimal().unwrap().precision(), precision);
            assert!(field.custom_metadata().is_none_or(|entries| entries.iter().all(|entry| entry.key() != Some(rtdb_value::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY))));
            assert!(field.custom_metadata().is_none_or(|entries| entries.iter().all(|entry| entry.key() != Some(rtdb_value::decimal_arrow::INTERNAL_DECIMAL_PRECISION_KEY))));
            let bytes = schema_message(&schema, &memory).unwrap();
            assert_eq!(from_field(rtdb_format::ipc::read_schema_message(&bytes).unwrap().field(0)).unwrap(), ty);
            drop(bytes);
            let mut decoder = Decoder::new(memory.clone()); decoder.decode(header).unwrap();
            let encoded = Encoder::new(&schema, &memory).unwrap().batch(&batch, &memory).unwrap();
            let decoded = decoder.decode(encoded.into_iter().next().unwrap()).unwrap().unwrap();
            assert_eq!(read_value(decoded.batch().schema().field(0), decoded.batch().column(0).as_ref(), 0).unwrap(), value);
            let bytes = parameter_ipc(&batch, &memory).unwrap().unwrap(); let parameters = parameter_batch(&bytes, &memory).unwrap();
            let args = arguments(&parameters, &memory).unwrap();
            assert_eq!(args.types(), &[ty]); assert_eq!(&*args.rows().next().unwrap().unwrap(), &[value]);
            drop(args); drop(parameters); drop(bytes); drop(decoded); drop(decoder); assert_eq!(memory.used_bytes(), 0);
        }
    }
    #[test]
    fn flight_encoder_rejects_a_different_full_scale_before_allocating_output() {
        let memory = MemoryBudget::new(1 << 20);
        let schema = |scale| Schema::new(vec![rtdb_columnar::to_field("value", &rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Decimal { precision: 3, scale, bit_width: 128 })).unwrap()]);
        let mut encoder = Encoder::new(&schema(129), &memory).unwrap();
        let before = memory.used_bytes();
        assert!(encoder.batch(&RecordBatch::new_empty(Arc::new(schema(130))), &memory).is_err());
        assert_eq!(memory.used_bytes(), before); drop(encoder); assert_eq!(memory.used_bytes(), 0);
    }
    #[test]
    fn narrow_flight_schema_bytes_match_arrow_schema_as_ipc() {
        let memory = MemoryBudget::new(1 << 20);
        let schema = Schema::new(vec![Field::new("value", DataType::Decimal128(3, 1), true)]);
        let options = IpcWriteOptions::default();
        let expected: arrow_flight::SchemaResult = arrow_flight::SchemaAsIpc::new(&schema, &options).try_into().unwrap();
        assert_eq!(schema_message(&schema, &memory).unwrap().as_ref(), expected.schema.as_ref());
        let expected: FlightData = arrow_flight::SchemaAsIpc::new(&schema, &options).into();
        assert_eq!(schema_data(&schema, &memory).unwrap().data_header, expected.data_header);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn flight_delta_dictionary_concat_runs_through_funded_kernel_and_releases_on_drop() {
        use arrow_array::{DictionaryArray, Int32Array, StringArray, types::Int32Type};

        let first = RecordBatch::try_from_iter([(
            "tag",
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![0, 1]),
                    Arc::new(StringArray::from(vec!["a", "b"])),
                )
                .unwrap(),
            ) as ArrayRef,
        )])
        .unwrap();
        let second = RecordBatch::try_from_iter([(
            "tag",
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![0, 2]),
                    Arc::new(StringArray::from(vec!["a", "b", "c"])),
                )
                .unwrap(),
            ) as ArrayRef,
        )])
        .unwrap();

        let options = IpcWriteOptions::default();
        let generator = IpcDataGenerator::default();
        let mut tracker = DictionaryTracker::new(false);
        let schema_msg = generator.schema_to_bytes_with_dictionary_tracker(
            first.schema_ref(),
            &mut tracker,
            &options,
        );
        let (dicts1, rec1) = generator
            .encode(&first, &mut tracker, &options, &mut CompressionContext::default())
            .unwrap();
        let (dicts2, rec2) = generator
            .encode(&second, &mut tracker, &options, &mut CompressionContext::default())
            .unwrap();

        let memory = MemoryBudget::new(2 << 20);
        let mut decoder = Decoder::new(Arc::clone(&memory));
        assert!(decoder.decode(schema_msg.into()).unwrap().is_none());
        for d in dicts1 {
            assert!(decoder.decode(d.into()).unwrap().is_none());
        }
        let decoded1 = decoder.decode(rec1.into()).unwrap().unwrap();
        assert_eq!(decoded1.batch(), &first);
        for d in dicts2 {
            assert!(decoder.decode(d.into()).unwrap().is_none());
        }
        let decoded2 = decoder.decode(rec2.into()).unwrap().unwrap();
        assert_eq!(decoded2.batch(), &second);
        let credit = rtdb_budget::credit::Credit::new(&memory);
        let mut a = rtdb_columnar::FundedStringBuilder::new(&credit);
        a.append_value("a").unwrap();
        a.append_value("b").unwrap();
        let mut b = rtdb_columnar::FundedStringBuilder::new(&credit);
        b.append_value("c").unwrap();
        let combined = dictionary::append(
            &rtdb_columnar::FundedColumnBuilder::finish(a).unwrap(),
            &rtdb_columnar::FundedColumnBuilder::finish(b).unwrap(),
            &memory,
        )
        .unwrap();
        assert_eq!(combined.len(), 3);
        drop((combined, credit, decoded1, decoded2, decoder));
        assert_eq!(memory.used_bytes(), 0);
    }
}


pub const WRITER_EPOCH_HEADER: &str = "x-rtdb-writer-epoch";

pub fn writer_epoch_header(metadata: &tonic::metadata::MetadataMap) -> Result<Option<u64>, tonic::Status> {
    let mut named = metadata.get_all(WRITER_EPOCH_HEADER).iter();
    let Some(epoch) = named.next() else { return Ok(None) };
    let invalid = || tonic::Status::invalid_argument("x-rtdb-writer-epoch names one writer epoch in decimal");
    let epoch = epoch.to_str().map_err(|_| invalid())?;
    if named.next().is_some() || !epoch.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }
    epoch.parse::<u64>().map(Some).map_err(|_| invalid())
}

pub fn require_writer_epoch(epoch: Option<u64>) -> Result<u64, tonic::Status> {
    epoch.ok_or_else(|| tonic::Status::invalid_argument("x-rtdb-writer-epoch is required"))
}


#[cfg(test)]
mod writer_epoch_tests {
    use super::*;

    #[test]
    fn writer_epoch_header_requires_one_decimal_value() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        assert_eq!(require_writer_epoch(writer_epoch_header(&metadata).unwrap()).unwrap_err().code(), tonic::Code::InvalidArgument);
        for bad in ["+9", "-9", "9.0", "18446744073709551616"] {
            metadata.insert(WRITER_EPOCH_HEADER, bad.parse().unwrap());
            assert!(writer_epoch_header(&metadata).is_err(), "{bad}");
        }
        metadata.insert(WRITER_EPOCH_HEADER, "9".parse().unwrap());
        assert_eq!(require_writer_epoch(writer_epoch_header(&metadata).unwrap()).unwrap(), 9);
        metadata.append(WRITER_EPOCH_HEADER, "9".parse().unwrap());
        assert!(writer_epoch_header(&metadata).is_err());
    }
}
