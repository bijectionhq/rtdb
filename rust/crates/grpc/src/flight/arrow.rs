#[path = "arrow_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrow_step;

use std::{borrow::Cow, sync::Arc};
#[cfg(test)]
use arrow_array::ArrayRef;
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_flight::FlightData;
#[cfg(test)]
use arrow_ipc::writer::{IpcWriteContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use arrow_schema::{DataType, Schema};
#[cfg(test)]
use arrow_schema::SchemaRef;
use bytes::Bytes;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::arguments::{ParameterTypes, validate_argument_columns};
use rtdb_storage_encoding::logical::LogicalType;
#[cfg(test)]
use rtdb_storage_encoding::value::Value;
use tokio::sync::OnceCell;
use tonic::Status;
#[cfg(test)]
use super::arrow_error as arrow;
use rtdb_wire::grpc::anomaly as status;

use super::decode::{FlightDecodeError, FlightDecoder};
pub mod frames;
mod record;

struct RetainedBytes<B> { bytes: B, _reservation: Arc<MemoryReservation> }
impl<B: AsRef<[u8]>> AsRef<[u8]> for RetainedBytes<B> { fn as_ref(&self) -> &[u8] { self.bytes.as_ref() } }
pub fn retain(bytes: impl Into<Bytes>, reservation: Arc<MemoryReservation>) -> Bytes {
    let bytes: Bytes = bytes.into();
    Bytes::from_owner(RetainedBytes { bytes, _reservation: reservation })
}
pub fn add(left: usize, right: usize) -> Result<usize, Status> { allocation(arrow_step::sum(left, right)) }
pub fn mul(value: usize, factor: usize) -> Result<usize, Status> { allocation(arrow_step::product(value, factor)) }
fn allocation(bytes: Option<usize>) -> Result<usize, Status> {
    bytes.ok_or_else(|| Status::invalid_argument("Flight allocation size overflow"))
}
pub fn schema_bound(schema: &Schema) -> Result<usize, Status> {
    rtdb_columnar::arguments::schema_bound(schema).map_err(|error| Status::invalid_argument(error.to_string()))
}
pub struct OwnedSchema { schema: Schema, reservation: Arc<MemoryReservation> }
impl std::ops::Deref for OwnedSchema { type Target = Schema; fn deref(&self) -> &Schema { &self.schema } }
impl OwnedSchema {
    pub fn build(bound: usize, memory: &Arc<MemoryBudget>, build: impl FnOnce() -> Result<Schema, Status>) -> Result<Self, Status> {
        let reservation = memory.reserve(bound).map_err(status)?;
        Ok(Self { schema: build()?, reservation })
    }
    pub fn empty(memory: &Arc<MemoryBudget>) -> Result<Self, Status> { Self::build(arrow_step::schema_base(), memory, || Ok(Schema::empty())) }
    pub fn of_fields<'a>(
        fields: impl Iterator<Item = (&'a str, &'a LogicalType)> + Clone,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self, Status> {
        let bound = fields.clone().try_fold(arrow_step::schema_base(), |bytes, (name, data_type)| {
            let field = allocation(arrow_step::field_size(name.len(), data_type.retained_bytes().map_err(status)?))?;
            allocation(arrow_step::schema_with_field(bytes, field))
        })?;
        Self::build(bound, memory, || {
            let fields = fields.map(|(name, data_type)| {
                rtdb_columnar::to_field(name, data_type).map_err(status)
            }).collect::<Result<Vec<_>, _>>()?;
            Ok(Schema::new(fields))
        })
    }
}

/// Once IPC has finished, only the output allocation and its ownership descriptors travel with the message.
fn encoded_bytes(output: Vec<u8>, mut charge: Arc<MemoryReservation>) -> Result<Bytes, Status> {
    let retained = allocation(arrow_step::encoded_space(output.capacity(), size_of::<FlightData>()))?;
    rtdb_ipc::funded::sole_grant(&mut charge).map_err(status)?.settle_to(retained).map_err(status)?;
    Ok(Bytes::from_owner(RetainedBytes { bytes: output, _reservation: charge }))
}

pub fn schema_message(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
    let charge = memory.reserve(schema_bound(schema)?).map_err(status)?;
    let bytes = rtdb_ipc::write_schema_message_with_options(schema, &rtdb_arrow_ipc::writer::IpcWriteOptions::default()).map_err(status)?;
    encoded_bytes(bytes, charge)
}
pub fn schema_data(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<FlightData, Status> {
    let charge = memory.reserve(schema_bound(schema)?).map_err(status)?;
    let header = rtdb_ipc::write_schema_header_with_options(schema, &rtdb_arrow_ipc::writer::IpcWriteOptions::default()).map_err(status)?;
    Ok(flight_data(encoded_bytes(header, charge)?, Bytes::new()))
}
/// Converts the funded Arrow IPC messages to the Flight protobuf envelope.
pub struct Encoder(rtdb_ipc::funded::Encoder);

impl Encoder {
    pub fn new(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self, Status> {
        rtdb_ipc::funded::Encoder::new(schema, memory).map(Self).map_err(status)
    }

    pub fn batch(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Vec<FlightData>, Status> {
        self.0.batch(batch, memory, flight_data).map_err(status)
    }

    pub fn declared_batch(&mut self, batch: &rtdb_columnar::DeclaredBatch, memory: &Arc<MemoryBudget>) -> Result<Vec<FlightData>, Status> {
        self.0.declared_batch(batch, memory, flight_data).map_err(status)
    }

    pub fn reserved_singleton(&mut self, batch: RecordBatch, charge: Arc<MemoryReservation>, bound: usize) -> Result<Vec<FlightData>, Status> {
        self.0.reserved_singleton(batch, charge, bound, flight_data).map_err(status)
    }
}

fn flight_data(data_header: Bytes, data_body: Bytes) -> FlightData {
    FlightData { data_header, data_body, ..Default::default() }
}

/// One page of a query answer. The flat IPC planner yields exactly one record and needs no frame vector.
/// The general encoder may emit dictionaries before the record.
#[derive(Debug)]
pub struct AnswerFrames(FrameSource);

#[derive(Debug)]
enum FrameSource {
    Record(Option<(Bytes, Bytes)>),
    Encoded(std::vec::IntoIter<FlightData>),
}

impl AnswerFrames {
    fn record(header: Bytes, body: Bytes) -> Self {
        Self(FrameSource::Record(Some((header, body))))
    }

    fn encoded(frames: Vec<FlightData>) -> Self {
        Self(FrameSource::Encoded(frames.into_iter()))
    }
}

impl Iterator for AnswerFrames {
    type Item = FlightData;

    fn next(&mut self) -> Option<FlightData> {
        match &mut self.0 {
            FrameSource::Record(record) => arrow_step::take_record(record).map(|(header, body)| flight_data(header, body)),
            FrameSource::Encoded(frames) => frames.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = match &self.0 {
            FrameSource::Record(record) => usize::from(record.is_some()),
            FrameSource::Encoded(frames) => frames.len(),
        };
        arrow_step::frame_hint(remaining)
    }
}

impl ExactSizeIterator for AnswerFrames {}

/// One advertised declaration and one IPC encoder for the lifetime of a query answer.
pub struct AnswerEncoder {
    declared: rtdb_columnar::DeclaredSchema,
    encoder: Encoder,
    memory: Arc<MemoryBudget>,
}

impl AnswerEncoder {
    pub fn new(schema: OwnedSchema, memory: Arc<MemoryBudget>) -> Result<Self, Status> {
        let encoder = Encoder::new(&schema, &memory)?;
        let declared = rtdb_columnar::DeclaredSchema::with_reservation(schema.schema, schema.reservation);
        Ok(Self { declared, encoder, memory })
    }

    /// The answer may retain a funded value buffer until HTTP/2 releases it.
    /// The caller must own the page, including while encoding it on the cursor's CPU allowance.
    pub fn encode(&mut self, batch: Cow<'_, FundedBatch>) -> Result<AnswerFrames, Status> {
        if let Some(record) = self.exact_flat(&batch) {
            if let Some(frames) = record::flat_record(&batch, &self.memory)? {
                return Ok(frames);
            }
            return self.encoder.batch(record, &self.memory).map(AnswerFrames::encoded);
        }
        let declared = self.declared.conform(batch.into_owned(), &self.memory).map_err(status)?;
        self.encoder.declared_batch(&declared, &self.memory).map(AnswerFrames::encoded)
    }

    /// Only a matching flat page can discharge every required field from top-level validity alone.
    /// Nested, encoded and relaid pages always pass through the IPC declaration checker.
    fn exact_flat<'a>(&self, batch: &'a FundedBatch) -> Option<&'a RecordBatch> {
        let record = batch.as_record_batch();
        let schema = self.declared.schema();
        arrow_step::matching_record(record.schema_ref() == schema, record).filter(|page| flat_columns(page))
    }
}

fn flat_columns(page: &RecordBatch) -> bool {
    page.schema_ref().fields().iter().zip(page.columns()).all(|(field, column)| {
        arrow_step::flat_field(
            matches!(field.data_type(), DataType::Dictionary(..) | DataType::RunEndEncoded(..)),
            field.data_type().is_nested(),
            field.is_nullable(),
            column.null_count(),
        )
    })
}

/// Maps the format decoder's Arrow frame results to the Flight protobuf envelope.
pub struct Decoder(FlightDecoder);

impl Decoder {
    pub fn new(memory: Arc<MemoryBudget>) -> Self { Self(FlightDecoder::new(memory)) }

    pub fn empty_batch(&self) -> Option<FundedBatch> { self.0.empty_batch() }

    pub fn decode(&mut self, data: FlightData) -> Result<Option<FundedBatch>, Status> {
        self.0.decode(data.data_header, data.data_body).map_err(|error| match error {
            FlightDecodeError::Invalid(message) => Status::invalid_argument(message),
            FlightDecodeError::Admission(error) => status(error),
        })
    }
}

pub fn parameter_ipc(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Bytes>, Status> {
    if !arrow_step::writes_parameters(batch.num_columns()) { return Ok(None); }
    let arrays = batch.get_array_memory_size();
    let expanded = allocation(arrow_step::array_space(arrays))?;
    let schema = batch.schema_ref();
    let schema_bytes = schema_bound(schema)?;
    let bound = allocation(arrow_step::stream_space(expanded, schema_bytes))?;
    if arrow_step::plan_spans(arrays, batch.num_columns()) && flat_columns(batch) {
        if let Some(stream) = record::parameter_stream(batch, schema_bytes, memory)? {
            return Ok(Some(stream));
        }
    }
    let charge = memory.reserve(bound).map_err(status)?;
    let output = rtdb_ipc::write_arrow_stream(schema, std::slice::from_ref(batch), rtdb_arrow_ipc::writer::IpcWriteOptions::default(), memory).map_err(status)?;
    encoded_bytes(output, charge).map(Some)
}
pub fn parameter_batch(bytes: &Bytes, memory: &Arc<MemoryBudget>) -> Result<FundedBatch, Status> {
    let backing = memory.reserve(bytes.len()).map_err(status)?;
    let input = Buffer::from(retain(bytes.clone(), backing));
    let stream = rtdb_ipc::OwnedStream::read_buffer(input, memory).map_err(status)?;
    let schema = Arc::clone(stream.schema());
    if let Some(page) = stream.into_pages().into_iter().next() {
        return Ok(page);
    }
    let charge = memory.reserve(schema_bound(&schema)?).map_err(status)?;
    Ok(FundedBatch::empty(schema).with_schema_reservation(charge))
}

pub struct BoundParameters {
    batch: FundedBatch,
    _schema: Option<Arc<MemoryReservation>>,
    query_types: OnceCell<ParameterTypes>,
}

impl BoundParameters {
    pub fn new(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>, Status> {
        let schema = memory.reserve(schema_bound(batch.as_record_batch().schema_ref())?).map_err(status)?;
        let adapted = rtdb_ipc::adapt_stream_batch(batch.as_record_batch()).map_err(status)?;
        let separate = arrow_step::needs_schema_owner(adapted.is_some(), batch.owns_schema());
        let (batch, schema) = match adapted {
            Some(adapted) => {
                // The adapted arrays reinterpret the decoded buffers, so each keeps its source column's owners.
                let columns = batch.columns().iter().zip(adapted.columns())
                    .map(|(column, array)| column.checked_view(Arc::clone(array)))
                    .collect::<rtdb_value::error::Result<Vec<_>>>().map_err(status)?;
                let funded = FundedBatch::from_columns(adapted.schema(), columns, adapted.num_rows()).map_err(status)?
                    .with_schema_reservation(schema);
                (funded, None)
            }
            None => (batch, separate.then_some(schema)),
        };
        Ok(Arc::new(Self { batch, _schema: schema, query_types: OnceCell::new() }))
    }

    #[cfg(test)]
    pub fn empty(schema: &SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>, Status> {
        let bound = schema_bound(schema)?;
        let scratch = memory.reserve(mul(bound, 2)?).map_err(status)?;
        let batch = RecordBatch::new_empty(Arc::clone(schema));
        let batch = FundedBatch::admit_raw(batch, memory).map_err(status)?;
        let bound = Self::new(batch, memory)?;
        drop(scratch);
        Ok(bound)
    }

    pub fn batch(&self) -> &RecordBatch { self.batch.as_record_batch() }

    pub fn funded_batch(&self) -> &FundedBatch { &self.batch }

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
        rtdb_columnar::arguments::first_query_row(self.batch(), types, memory).map_err(status)
    }

    pub fn admit_arguments<T>(
        &self,
        memory: &Arc<MemoryBudget>,
        bind: impl FnOnce(FundedBatch, &Arc<MemoryBudget>) -> rtdb_value::error::Result<T>,
        types: impl FnOnce(&T) -> &[LogicalType],
    ) -> Result<T, Status> {
        admit_arguments(&self.batch, memory, bind, types)
    }
}
#[cfg(test)]
fn parameter_header<'a>(bytes: &'a [u8], position: &mut usize) -> Result<Option<&'a [u8]>, Status> {
    fn read_length(bytes: &[u8], position: &mut usize) -> Result<i32, Status> {
        let end = add(*position, 4)?;
        let length = bytes.get(*position..end).ok_or_else(|| Status::invalid_argument("Truncated parameter IPC"))?;
        *position = end;
        Ok(i32::from_le_bytes(length.try_into().map_err(arrow)?))
    }

    if *position == bytes.len() { return Ok(None); }
    let mut length = read_length(bytes, position)?;
    if length == -1 { length = read_length(bytes, position)?; }
    if length == 0 { return Ok(None); }
    let end = add(*position, usize::try_from(length).map_err(arrow)?)?;
    let header = bytes.get(*position..end).ok_or_else(|| Status::invalid_argument("Truncated parameter schema"))?;
    *position = end;
    Ok(Some(header))
}

fn admit_arguments<T>(
    batch: &FundedBatch,
    memory: &Arc<MemoryBudget>,
    bind: impl FnOnce(FundedBatch, &Arc<MemoryBudget>) -> rtdb_value::error::Result<T>,
    types: impl FnOnce(&T) -> &[LogicalType],
) -> Result<T, Status> {
    let record = batch.as_record_batch();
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
    use rtdb_storage_encoding::value::Value;
    use rtdb_tx_contract::values::SqlArguments;
    use arrow_schema::Field;

    #[test]
    fn parameter_growth_charges_both_buffers_through_the_last_representable_byte() {
        assert_eq!(arrow_step::parameter_suffix(16, 64, 8), Some(88));
        assert_eq!(arrow_step::parameter_suffix(1, usize::MAX - 8, 8), None);
        assert_eq!(arrow_step::parameter_suffix(0, usize::MAX, 1), None);
        let capacity = usize::MAX - (40 + 88 + 32 + 256);
        assert_eq!(arrow_step::parameter_peak(capacity, 40, 88, 32), Some(usize::MAX));
        assert_eq!(arrow_step::parameter_peak(capacity + 1, 40, 88, 32), None);
    }

    #[test]
    fn single_record_has_an_exact_hint_and_is_consumed_once() {
        let mut frames = AnswerFrames::record(Bytes::from_static(b"header"), Bytes::from_static(b"body"));
        assert_eq!(frames.size_hint(), (1, Some(1)));
        let frame = frames.next().unwrap();
        assert_eq!(frame.data_header.as_ref(), b"header");
        assert_eq!(frame.data_body.as_ref(), b"body");
        assert_eq!(frames.size_hint(), (0, Some(0)));
        assert!(frames.next().is_none());
        assert_eq!(frames.size_hint(), (0, Some(0)));
    }

    #[test]
    fn encoded_space_includes_envelope_and_owner_until_overflow() {
        assert_eq!(arrow_step::encoded_space(0, 32), Some(288));
        assert_eq!(arrow_step::encoded_space(usize::MAX - 288, 32), Some(usize::MAX));
        assert_eq!(arrow_step::encoded_space(usize::MAX - 287, 32), None);
        assert_eq!(arrow_step::encoded_space(0, usize::MAX), None);
    }

    #[test]
    fn only_plain_flat_fields_can_use_top_level_validity() {
        assert!(arrow_step::flat_field(false, false, false, 0));
        assert!(arrow_step::flat_field(false, false, true, 1));
        assert!(!arrow_step::flat_field(false, false, false, 1));
        assert!(!arrow_step::flat_field(true, false, true, 0));
        assert!(!arrow_step::flat_field(false, true, true, 0));
    }

    fn arguments(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<SqlArguments, Status> {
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
            assert_eq!(decoder.decode(frames.next().unwrap()).unwrap().unwrap().as_record_batch(), batch);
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
        let (dictionaries, record) = encoder.encode(&batch, &mut tracker, &options, &mut IpcWriteContext::default()).unwrap();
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

        let retained = decoded.as_record_batch().column(0).clone();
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
            let batch = message.header_as_record_batch().or_else(|| {
                message.header_as_dictionary_batch().and_then(|dictionary| dictionary.data())
            }).unwrap();
            let node = batch.nodes().unwrap().get(0);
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
            let (dictionaries, record) = generator.encode(&batch, &mut tracker, &options, &mut IpcWriteContext::default()).unwrap();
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
            assert_eq!(decoded.as_record_batch(), &batch);
            let array = decoded.as_record_batch().column(0).to_data();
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
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(Arc::clone(&schema), columns).unwrap(), &memory).unwrap();
        let arguments = arguments(&batch, &memory).unwrap();
        let expected: Vec<Vec<Value>> = (0..2).map(|row| (0..3).map(|column| read_value(schema.field(column), batch.as_record_batch().column(column).as_ref(), row).unwrap()).collect()).collect();
        assert_eq!(arguments.rows().map(|row| row.unwrap().to_vec()).collect::<Vec<_>>(), expected);
    }
    #[test]
    fn frame_iteration_keeps_dictionary_order_and_releases_an_unsent_record_on_cancel() {
        let memory = MemoryBudget::new(1024);
        let frames = || AnswerFrames::encoded(vec![
            flight_data(Bytes::from_static(b"dictionary"), Bytes::new()),
            flight_data(Bytes::from_static(b"record"), retain(vec![7; 64], memory.reserve(64).unwrap())),
        ]);
        let mut pending = frames();
        assert_eq!(pending.len(), 2);
        assert_eq!(pending.next().unwrap().data_header.as_ref(), b"dictionary");
        assert_eq!(pending.len(), 1);
        assert_eq!(memory.used_bytes(), 64);
        drop(pending);
        assert_eq!(memory.used_bytes(), 0);
        let mut all = frames();
        assert_eq!(all.next().unwrap().data_header.as_ref(), b"dictionary");
        assert_eq!(all.next().unwrap().data_header.as_ref(), b"record");
        assert_eq!(all.len(), 0);
        assert!(all.next().is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_flat_slice_borrows_the_record_and_uses_one_declaration_across_batches() {
        let memory = MemoryBudget::new(1 << 22);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false), Field::new("v", DataType::Int64, true),
        ]));
        let record = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])), Arc::new(Int64Array::from(vec![Some(4), None, Some(6)])),
        ]).unwrap().slice(1, 2);
        let batch = FundedBatch::admit_raw(record, &memory).unwrap();
        let owned = OwnedSchema::build(schema_bound(&schema).unwrap(), &memory, || Ok((*schema).clone())).unwrap();
        let mut encoder = AnswerEncoder::new(owned, Arc::clone(&memory)).unwrap();
        assert!(std::ptr::eq(encoder.exact_flat(&batch).unwrap(), batch.as_record_batch()));
        let pressure = memory.reserve(memory.available_bytes()).unwrap();
        let declared = encoder.declared.conform(batch.clone(), &memory).unwrap();
        assert!(Arc::ptr_eq(declared.declared_schema(), encoder.declared.schema()));
        drop((pressure, declared));
        let borrowed = encoder.encode(Cow::Borrowed(&batch)).unwrap();
        let first = encoder.encode(Cow::Owned(batch)).unwrap();
        assert!(borrowed.eq(first));
        drop(encoder);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn nested_and_reordered_pages_follow_the_advertised_declaration() {
        let memory = MemoryBudget::new(1 << 22);
        let nested = arrow_array::StructArray::from(vec![(
            Arc::new(Field::new("item", DataType::Int64, false)), Arc::new(Int64Array::from(vec![7])) as ArrayRef,
        )]);
        let nested = RecordBatch::try_from_iter([("v", Arc::new(nested) as ArrayRef)]).unwrap();
        let ordered = RecordBatch::try_from_iter([
            ("a", Arc::new(Int64Array::from(vec![11])) as ArrayRef),
            ("b", Arc::new(Int64Array::from(vec![22])) as ArrayRef),
        ]).unwrap();
        let reversed = ordered.project(&[1, 0]).unwrap();
        for (page, expected) in [(nested.clone(), nested), (reversed, ordered)] {
            let schema = expected.schema_ref();
            let owned = OwnedSchema::build(schema_bound(schema).unwrap(), &memory, || Ok(schema.as_ref().clone())).unwrap();
            let mut answer = AnswerEncoder::new(owned, Arc::clone(&memory)).unwrap();
            let funded = FundedBatch::admit_raw(page, &memory).unwrap();
            assert!(answer.exact_flat(&funded).is_none());
            let mut encoded = answer.encode(Cow::Borrowed(&funded)).unwrap();
            let mut decoder = Decoder::new(Arc::clone(&memory));
            decoder.decode(schema_data(schema, &memory).unwrap()).unwrap();
            let output = decoder.decode(encoded.next().unwrap()).unwrap().unwrap();
            assert_eq!(output.as_record_batch(), &expected);
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_required_timestamp_refuses_a_conformed_null_before_sending_a_batch() {
        let memory = MemoryBudget::new(1 << 22);
        let target = Schema::new(vec![Field::new("v", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), false)]);
        let source = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("v", DataType::Null, true)])), vec![Arc::new(arrow_array::NullArray::new(1))]).unwrap();
        let batch = FundedBatch::admit_raw(source, &memory).unwrap();
        let header = schema_data(&target, &memory).unwrap();
        let message = arrow_ipc::root_as_message(&header.data_header).unwrap();
        assert!(!message.header_as_schema().unwrap().fields().unwrap().get(0).nullable());
        let owned = OwnedSchema::build(schema_bound(&target).unwrap(), &memory, || Ok(target)).unwrap();
        let mut encoder = AnswerEncoder::new(owned, Arc::clone(&memory)).unwrap();
        let page = encoder.declared.conform(batch.clone(), &memory).unwrap();
        assert!(encoder.encoder.batch(page.batch(), &memory).is_err());
        let refusal = rtdb_ipc::funded::check_declared_nulls(&page).unwrap_err();
        assert_eq!(refusal.code, rtdb_ipc::errors::NULL_IN_REQUIRED_COLUMN);
        let expected = status(refusal);
        for error in [encoder.encode(Cow::Borrowed(&batch)).unwrap_err(), encoder.encode(Cow::Owned(batch)).unwrap_err()] {
            assert_eq!(error.code(), expected.code());
            assert_eq!(error.message(), expected.message());
        }
        drop((page, header, encoder));
        assert_eq!(memory.used_bytes(), 0);
    }
    #[test]
    fn streaming_arrow_buffers_remain_charged_after_encoder_and_batch_drop() {
        let memory = MemoryBudget::new(1 << 20); let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![Some(42), None]))]).unwrap();
        let mut encoder = Encoder::new(&schema, &memory).unwrap(); let data = encoder.batch(&batch, &memory).unwrap(); drop(batch); drop(encoder); assert!(memory.used_bytes() > 0);
        let mut decoder = Decoder::new(memory.clone()); decoder.decode(schema_data(&schema, &memory).unwrap()).unwrap(); let batch = decoder.decode(data.into_iter().next().unwrap()).unwrap().unwrap();
        let cloned = batch.as_record_batch().column(0).clone(); drop(batch); drop(decoder); assert!(memory.used_bytes() > 0); assert_eq!(cloned.as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);
        drop(cloned); assert_eq!(memory.used_bytes(), 0);
    }
    #[test]
    fn encoded_output_retains_its_capacity_until_the_last_slice_is_released() {
        let memory = MemoryBudget::new(1 << 20);
        let mut output = Vec::with_capacity(4096);
        output.extend_from_slice(b"message");
        let pointer = output.as_ptr();
        let held = output.capacity() + size_of::<FlightData>() + 256;
        let encoded = encoded_bytes(output, memory.reserve(64 << 10).unwrap()).unwrap();
        assert_eq!(encoded.as_ptr(), pointer);
        let tail = encoded.slice(2..);
        drop(encoded);
        assert_eq!(memory.used_bytes(), held);
        drop(tail);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn schemas_and_small_parameter_tickets_release_the_encoding_workspace() {
        let batch = RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![1; 1024])) as ArrayRef)]).unwrap();
        let schema = batch.schema_ref();
        let bound = schema_bound(schema).unwrap();
        for framed in [false, true] {
            let memory = MemoryBudget::new(bound);
            let bytes = if framed {
                schema_message(schema, &memory).unwrap()
            } else {
                schema_data(schema, &memory).unwrap().data_header
            };
            assert_eq!(memory.peak_bytes(), bound);
            assert!((bytes.len()..bound).contains(&memory.used_bytes()));
            drop(bytes);
            assert_eq!(memory.used_bytes(), 0);
        }
        let peak = batch.get_array_memory_size() * 4 + bound;
        let memory = MemoryBudget::new(peak);
        let bytes = parameter_ipc(&batch, &memory).unwrap().unwrap();
        assert_eq!(memory.peak_bytes(), peak);
        assert!((bytes.len()..peak).contains(&memory.used_bytes()));
        drop(bytes);
        assert_eq!(memory.used_bytes(), 0);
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
        assert_eq!(args.types(), &[LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64)]);
        assert_eq!(args.row_count(), 0);
        drop(args);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn parameter_type_projection_admits_and_releases_metadata_for_empty_batches() {
        let child_names = (0..16).map(|index| format!("field_{}_{index}", "x".repeat(512))).collect::<Vec<_>>();
        let children = child_names.iter().map(|name| Field::new(name.as_str(), DataType::Int64, false)).collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(vec![Field::new("arg", DataType::Struct(children.into()), false)]));
        let expected = LogicalType::Struct(child_names.iter().map(|name| (name.clone(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64))).collect());
        let batch = RecordBatch::new_empty(Arc::clone(&schema));
        let bound = schema_bound(&schema).unwrap();

        let batch_memory = MemoryBudget::new(1 << 24);
        let owned = FundedBatch::admit_raw(batch.clone(), &batch_memory).unwrap();
        let short = MemoryBudget::new(bound - 1);
        for error in [
            ParameterTypes::from_batch(&batch, &short).map_err(status).err().unwrap(),
            arguments(&owned, &short).err().unwrap(),
        ] {
            assert_eq!(error.code(), tonic::Code::ResourceExhausted);
            let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error).unwrap();
            assert_eq!(anomaly.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted));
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
        let decoded_bound = schema_bound(round_trip.as_record_batch().schema_ref()).unwrap();
        let types = ParameterTypes::from_batch(round_trip.as_record_batch(), &decoded).unwrap();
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
        assert_eq!(batch_memory.used_bytes(), 0);
        assert!(memory.used_bytes() > 0);
        assert_eq!(memory.peak_bytes(), bound + memory.used_bytes());
        drop(args);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn bound_arguments_retain_arrow_and_admit_rows_only_when_read() {
        let memory = MemoryBudget::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("client-name", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![None, Some(17)]))]).unwrap();
        let bound = BoundParameters::new(FundedBatch::admit_raw(batch, &memory).unwrap(), &memory).unwrap();
        let restore = bound.admit_arguments(&memory, SqlArguments::from_arrow, SqlArguments::types).unwrap();
        drop(bound);
        let obstruction = memory.reserve(memory.limit_bytes() - memory.used_bytes()).unwrap();

        let error = restore.rows().next().unwrap().err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");

        drop(obstruction);
        assert_eq!(restore.rows().map(|row| row.unwrap().to_vec()).collect::<Vec<_>>(), [vec![Value::Null], vec![Value::I64(17)]]);
        drop(restore);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn ticket_arguments_reject_an_unreadable_value_after_the_first_row() {
        let memory = MemoryBudget::new(1 << 20);
        let field = rtdb_columnar::to_field("arg", &LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Uri)).unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(arrow_array::StringArray::from(vec!["https://xtdb.com", "bad uri"]))],
        ).unwrap();
        let bytes = parameter_ipc(&batch, &memory).unwrap().unwrap();
        let bound = BoundParameters::new(parameter_batch(&bytes, &memory).unwrap(), &memory).unwrap();

        assert!(bound.query_types(&memory).await.is_ok());
        let error = bound.validated_query_types(&memory).await.unwrap_err();

        let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error).unwrap();
        assert_eq!(anomaly.kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
    }

    #[tokio::test]
    async fn query_types_retry_after_memory_pressure_and_stay_with_the_bound_rows() {
        let memory = MemoryBudget::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("arg", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![None, Some(17)]))]).unwrap();
        let bound = BoundParameters::new(FundedBatch::admit_raw(batch, &memory).unwrap(), &memory).unwrap();

        let obstruction = memory.reserve(memory.available_bytes()).unwrap();
        assert!(bound.query_types(&memory).await.is_err());
        drop(obstruction);

        let types = bound.query_types(&memory).await.unwrap();
        assert_eq!(types, &[LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64).maybe()]);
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

        let column = Arc::clone(decoded.as_record_batch().column(0));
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

        assert_eq!(decoded.as_record_batch(), &batch);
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

        assert!(decoded.retained_bytes() < body * 3);
        assert_eq!(decoded.as_record_batch(), &batch);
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

        assert_eq!(decoded.as_record_batch(), &batch);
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
        assert_eq!(decoded.as_record_batch(), &batch);
        assert!(frames.next().is_none());
        drop(decoded);
        drop(decoder);
        assert_eq!(memory.used_bytes(), 0);

        let ticket = parameter_ipc(&batch, &encoding).unwrap().unwrap();
        assert_eq!(parameter_batch(&ticket, &memory).unwrap().as_record_batch(), &batch);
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
        assert_eq!(decoder.decode(frames.next().unwrap()).unwrap().unwrap().as_record_batch(), &batch);
        assert!(frames.next().is_none());
        drop(decoder);
        assert_eq!(memory.used_bytes(), 0);

        let ticket = parameter_ipc(&batch, &encoding).unwrap().unwrap();
        assert_eq!(parameter_batch(&ticket, &memory).unwrap().as_record_batch(), &batch);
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

            assert_eq!(decoded.as_record_batch(), batch);
            assert_eq!(decoded.as_record_batch().num_rows(), rows);
        }
        let bytes = parameter_ipc(&nulls, &encoding).unwrap().unwrap();
        let memory = MemoryBudget::new(64 << 10);
        assert_eq!(parameter_batch(&bytes, &memory).unwrap().as_record_batch(), &nulls);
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

        assert_eq!(decoder.decode(data).unwrap().unwrap().as_record_batch(), &batch);
        drop(decoder);
        assert_eq!(memory.used_bytes(), 0);

        let ticket = parameter_ipc(&batch, &encoding).unwrap().unwrap();
        assert_eq!(parameter_batch(&ticket, &memory).unwrap().as_record_batch(), &batch);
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

        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
        let anomaly = rtdb_wire::grpc::decode_status_anomaly(&error).unwrap();
        assert_eq!(anomaly.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted));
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
            &batch, &mut tracker, &options, &mut IpcWriteContext::default(),
        ).unwrap();
        assert!(dictionaries.is_empty());
        let data: FlightData = record.into();
        let memory = MemoryBudget::new(128 << 20);
        let mut decoder = Decoder::new(Arc::clone(&memory));
        decoder.decode(schema_data(batch.schema_ref(), &memory).unwrap()).unwrap();
        assert_eq!(decoder.decode(data.clone()).unwrap().unwrap().as_record_batch(), &batch);

        let message = arrow_ipc::root_as_message(&data.data_header).unwrap();
        let values = message.header_as_record_batch().unwrap().buffers().unwrap().get(2);
        let offset = values.offset() as usize;
        let mut body = data.data_body.to_vec();
        assert_eq!(i64::from_le_bytes(body[offset..offset + 8].try_into().unwrap()), 4096);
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

        let retained = BoundParameters::new(FundedBatch::admit_raw(batch, &memory).unwrap(), &memory).unwrap();

        assert_eq!(retained.batch().schema_ref(), decoded.as_record_batch().schema_ref());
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
            let ty = rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Decimal { precision, scale, bit_width: 128 });
            let value = Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new((-123i128).to_be_bytes().to_vec(), precision, scale, 128).unwrap());
            let schema = Arc::new(Schema::new(vec![rtdb_columnar::to_field("value", &ty).unwrap()]));
            let batch = RecordBatch::try_new(schema.clone(), vec![rtdb_columnar::copy_array(&ty, std::slice::from_ref(&value)).unwrap()]).unwrap();
            let header = schema_data(&schema, &memory).unwrap();
            let message = arrow_ipc::root_as_message(&header.data_header).unwrap();
            let field = message.header_as_schema().unwrap().fields().unwrap().get(0);
            assert_eq!(field.type_as_decimal().unwrap().scale(), scale);
            assert_eq!(field.type_as_decimal().unwrap().precision(), precision);
            assert!(field.custom_metadata().is_none_or(|entries| entries.iter().all(|entry| entry.key() != Some(rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY))));
            assert!(field.custom_metadata().is_none_or(|entries| entries.iter().all(|entry| entry.key() != Some(rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_PRECISION_KEY))));
            let bytes = schema_message(&schema, &memory).unwrap();
            assert_eq!(from_field(rtdb_ipc::read_schema_message(&bytes).unwrap().field(0)).unwrap(), ty);
            drop(bytes);
            let mut decoder = Decoder::new(memory.clone()); decoder.decode(header).unwrap();
            let encoded = Encoder::new(&schema, &memory).unwrap().batch(&batch, &memory).unwrap();
            let decoded = decoder.decode(encoded.into_iter().next().unwrap()).unwrap().unwrap();
            assert_eq!(read_value(decoded.as_record_batch().schema().field(0), decoded.as_record_batch().column(0).as_ref(), 0).unwrap(), value);
            let bytes = parameter_ipc(&batch, &memory).unwrap().unwrap(); let parameters = parameter_batch(&bytes, &memory).unwrap();
            let args = arguments(&parameters, &memory).unwrap();
            assert_eq!(args.types(), &[ty]); assert_eq!(&*args.rows().next().unwrap().unwrap(), &[value]);
            drop(args); drop(parameters); drop(bytes); drop(decoded); drop(decoder); assert_eq!(memory.used_bytes(), 0);
        }
    }
    #[test]
    fn flight_encoder_rejects_a_different_full_scale_before_allocating_output() {
        let memory = MemoryBudget::new(1 << 20);
        let schema = |scale| Schema::new(vec![rtdb_columnar::to_field("value", &rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Decimal { precision: 3, scale, bit_width: 128 })).unwrap()]);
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
    fn flight_delta_dictionary_keeps_the_prior_generation_after_refusal_and_decoder_drop() {
        use arrow_array::{DictionaryArray, Int32Array, StringArray, types::Int32Type};
        use arrow_ipc::writer::DictionaryHandling;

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

        let options = IpcWriteOptions::default().with_dictionary_handling(DictionaryHandling::Delta);
        let generator = IpcDataGenerator::default();
        let mut tracker = DictionaryTracker::new(false);
        let schema_msg = generator.schema_to_bytes_with_dictionary_tracker(
            first.schema_ref(),
            &mut tracker,
            &options,
        );
        let (dicts1, rec1) = generator
            .encode(&first, &mut tracker, &options, &mut IpcWriteContext::default())
            .unwrap();
        let (mut deltas, rec2) = generator
            .encode(&second, &mut tracker, &options, &mut IpcWriteContext::default())
            .unwrap();

        let memory = MemoryBudget::new(2 << 20);
        let mut decoder = Decoder::new(Arc::clone(&memory));
        assert!(decoder.decode(schema_msg.into()).unwrap().is_none());
        for d in dicts1 {
            assert!(decoder.decode(d.into()).unwrap().is_none());
        }
        let first_record: FlightData = rec1.into();
        let decoded1 = decoder.decode(first_record.clone()).unwrap().unwrap();
        assert_eq!(decoded1.as_record_batch(), &first);
        assert_eq!(deltas.len(), 1);
        let delta: FlightData = deltas.pop().unwrap().into();
        assert!(arrow_ipc::root_as_message(&delta.data_header).unwrap()
            .header_as_dictionary_batch().unwrap().isDelta());
        let truncated = FlightData { data_body: Bytes::new(), ..delta.clone() };
        let error = decoder.decode(truncated).err().unwrap();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "Arrow message body is truncated");
        let held = memory.used_bytes();
        let pressure = memory.reserve(memory.available_bytes()).unwrap();
        let error = decoder.decode(delta.clone()).err().unwrap();
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
        drop(pressure);
        assert_eq!(memory.used_bytes(), held);
        let after_refusal = decoder.decode(first_record).unwrap().unwrap();
        assert_eq!(after_refusal.as_record_batch(), &first);
        assert!(decoder.decode(delta).unwrap().is_none());
        let decoded2 = decoder.decode(rec2.into()).unwrap().unwrap();
        drop(decoder);
        assert_eq!(decoded1.as_record_batch(), &first);
        assert_eq!(decoded2.as_record_batch(), &second);
        drop((after_refusal, decoded1, decoded2));
        assert_eq!(memory.used_bytes(), 0);
    }
}
