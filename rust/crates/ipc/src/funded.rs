use std::io::{self, Write};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, OffsetSizeTrait, RecordBatch, UnionArray, cast::AsArray};
use arrow_buffer::Buffer;
use rtdb_arrow_ipc::writer::{CompressionContext, IpcWriteOptions};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, UnionFields};
use bytes::Bytes;
use rtdb_budget::{allocation::allocation_overflow, memory::{MemoryBudget, MemoryReservation}};
use rtdb_columnar::FundedBatch;
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

use super::{OwnedStream, admission::{addressable, allocation_add, allocation_mul}, invalid, within};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod funded_step;
use funded_step::{self as step, FrameEnd, Framing};

/// Whether `array` has a null where `declared`, or a field of a struct, list, map or union in it, declares none. A batch without such a null
/// costs the count of each array, which Arrow keeps. The cells are read only once a count is not zero, since a null row or a
/// part of a list or of a union leg that no row shows may hold anything.
fn breaks_declaration(declared: &Field, array: &dyn Array) -> bool {
    if step::null_is_undeclared(declared.is_nullable(), array.null_count()) { return true; }
    match declared.data_type() {
        DataType::Struct(fields) => struct_breaks(fields, array),
        DataType::List(item) => list_breaks::<i32>(item, array),
        DataType::FixedSizeList(item, _) => fixed_list_breaks(item, array),
        DataType::LargeList(item) => list_breaks::<i64>(item, array),
        DataType::Map(entry, _) => map_breaks(entry, array),
        DataType::Union(legs, _) => union_breaks(legs, array),
        _ => false,
    }
}

/// Whether a row of `array` that is not null shows a cell of `all` that breaks the declaration of `field`.
fn shows_break(field: &Field, array: &dyn Array, all: &dyn Array, cells: &dyn Fn(usize) -> ArrayRef) -> bool {
    breaks_declaration(field, all) && (0..array.len()).any(|row| array.is_valid(row) && breaks_declaration(field, cells(row).as_ref()))
}

fn struct_breaks(fields: &Fields, array: &dyn Array) -> bool {
    array.as_struct_opt().is_some_and(|rows| {
        fields.iter().zip(rows.columns()).any(|(field, cells)| shows_break(field, array, cells.as_ref(), &|row| cells.slice(row, 1)))
    })
}

fn list_breaks<O: OffsetSizeTrait>(item: &Field, array: &dyn Array) -> bool {
    array.as_list_opt::<O>().is_some_and(|rows| shows_break(item, array, rows.values().as_ref(), &|row| rows.value(row)))
}

fn fixed_list_breaks(item: &Field, array: &dyn Array) -> bool {
    array.as_fixed_size_list_opt().is_some_and(|rows| shows_break(item, array, rows.values().as_ref(), &|row| rows.value(row)))
}

fn map_breaks(entry: &Field, array: &dyn Array) -> bool {
    array.as_map_opt().is_some_and(|rows| shows_break(entry, array, rows.entries(), &|row| Arc::new(rows.value(row))))
}

fn union_breaks(legs: &UnionFields, array: &dyn Array) -> bool {
    array.as_union_opt()
        .is_some_and(|rows| legs.iter().filter(|(id, _)| holds_leg(rows, *id)).any(|(id, leg)| leg_breaks(id, leg, rows)))
}

fn holds_leg(rows: &UnionArray, id: i8) -> bool {
    matches!(rows.data_type(), DataType::Union(held, _) if held.iter().any(|(held, _)| held == id))
}

fn leg_breaks(id: i8, leg: &Field, rows: &UnionArray) -> bool {
    breaks_declaration(leg, rows.child(id).as_ref())
        && (0..rows.len()).any(|row| rows.type_id(row) == id && breaks_declaration(leg, rows.value(row).as_ref()))
}

/// Refuses a batch with a null that its declared schema leaves no room for. Whoever sends or exports a batch asks this first,
/// since a client reads the schema and not the validity of a column that has none.
pub fn check_declared_nulls(batch: &rtdb_columnar::DeclaredBatch) -> Result<()> {
    let mut columns = batch.declared_schema().fields().iter().zip(batch.batch().columns());
    match columns.find(|(field, column)| breaks_declaration(field, column.as_ref())) {
        None => Ok(()),
        Some((field, _)) => Err(Anomaly::from_code(crate::errors::NULL_IN_REQUIRED_COLUMN,
            format!("The answer has a null in column {}, which its schema declares without nulls", field.name()))),
    }
}

/// The grant of work that has not shared it yet. Bytes that are charged twice, or not at all, would break the budget, so a
/// shared grant refuses the work.
pub fn sole_grant(grant: &mut Arc<MemoryReservation>) -> Result<&mut MemoryReservation> {
    Arc::get_mut(grant).ok_or_else(|| Anomaly::from_code(crate::errors::BYTE_RESERVATION, "The grant of unfinished work is shared"))
}

#[derive(Clone, Debug)]
pub struct RetainedBytes { data: Bytes, _reservation: Arc<MemoryReservation> }

impl RetainedBytes {
    /// Adopts an existing allocation; producers of large payloads must reserve before allocating.
    pub fn new(data: Vec<u8>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(step::owned_bytes(data.capacity()).ok_or_else(allocation_overflow)?)?;
        Self::with_reservation(data, reservation)
    }
    pub fn as_slice(&self) -> &[u8] { &self.data }
    pub fn reservation_bytes(&self) -> usize { self._reservation.bytes() }
    pub fn into_parts(self) -> (Bytes, Arc<MemoryReservation>) {
        (self.data, self._reservation)
    }
    pub fn into_bytes(self) -> Bytes { Bytes::from_owner(self) }
    pub fn with_reservation(data: Vec<u8>, reservation: Arc<MemoryReservation>) -> Result<Self> {
        Self::with_reserved_suffix(data, 0, reservation)
    }
    pub fn with_reserved_suffix(data: Vec<u8>, start: usize, reservation: Arc<MemoryReservation>) -> Result<Self> {
        if !step::covers(reservation.bytes(), data.capacity()) { return Err(Anomaly::from_code(crate::errors::BYTE_RESERVATION, "Encoded payload exceeds its reservation")); }
        Ok(Self { data: Bytes::from(data).slice(start..), _reservation: reservation })
    }
    pub fn from_retained(data: Bytes, reservation: Arc<MemoryReservation>) -> Result<Self> {
        if !step::covers(reservation.bytes(), data.len()) { return Err(Anomaly::from_code(crate::errors::BYTE_RESERVATION, "Encoded payload exceeds its reservation")); }
        Ok(Self { data, _reservation: reservation })
    }
}

impl AsRef<[u8]> for RetainedBytes { fn as_ref(&self) -> &[u8] { self.as_slice() } }

pub struct Output {
    data: Vec<u8>,
    reservation: Arc<MemoryReservation>,
}

impl Output {
    pub fn new(memory: &Arc<MemoryBudget>, prefix_len: usize) -> Result<Self> {
        let reservation = memory.reserve(step::owned_bytes(prefix_len).ok_or_else(overflow)?)?;
        Ok(Self { data: vec![0; prefix_len], reservation })
    }

    pub fn len(&self) -> usize { self.data.len() }

    pub fn is_empty(&self) -> bool { self.data.is_empty() }

    pub fn reserve(&mut self, additional: usize) -> Result<()> {
        let required = step::extended(self.len(), additional).ok_or_else(overflow)?;
        let capacity = self.data.capacity();
        if !step::outgrows(required, capacity) { return Ok(()); }

        let (capacity, reservation) = reserve_growth(&self.reservation, capacity, required)?;
        let additional = capacity - self.len();
        self.data.try_reserve_exact(additional)
            .map_err(|error| Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, error.to_string()))?;
        self.reservation = reservation;
        Ok(())
    }

    pub fn append_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.reserve(bytes.len())?;
        self.data.extend_from_slice(bytes);
        Ok(())
    }

    pub fn write_stream<'a>(&mut self, schema: &Schema, pages: impl IntoIterator<Item = &'a RecordBatch>) -> Result<()> {
        let memory = Arc::clone(self.reservation.budget());
        let _schema = memory.reserve(rtdb_columnar::ipc::schema_translation_bound(schema)?)?;
        super::write::write_stream_to(schema, pages, self, &memory)?;
        Ok(())
    }

    pub fn into_parts(self) -> (Vec<u8>, Arc<MemoryReservation>) {
        (self.data, self.reservation)
    }
}

fn reserve_growth(
    reservation: &MemoryReservation, capacity: usize, required: usize,
) -> Result<(usize, Arc<MemoryReservation>)> {
    let preferred = step::preferred_capacity(capacity, required);
    let reserve = |capacity: usize| {
        reservation.budget().reserve(step::owned_bytes(capacity).ok_or_else(overflow)?)
    };
    // A reallocating growth can briefly keep the old allocation live.
    Ok(match reserve(preferred) {
        Err(_) if step::asks_exactly(preferred, required) => (required, reserve(required)?),
        result => (preferred, result?),
    })
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.append_bytes(bytes).map_err(io::Error::other)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

pub fn encode<'a>(schema: &Schema, pages: impl IntoIterator<Item = &'a RecordBatch>, memory: &Arc<MemoryBudget>) -> Result<RetainedBytes> {
    let mut output = Output::new(memory, 0)?;
    output.write_stream(schema, pages)?;
    let (data, reservation) = output.into_parts();
    RetainedBytes::with_reservation(data, reservation)
}

pub fn hash_batch(batch: &RecordBatch, memory: &Arc<MemoryBudget>, hash: &mut Sha256) -> Result<()> {
    let mut output = DigestOutput {
        hash,
        prefix: Vec::new(),
        framing: Framing::Prefix { offset: 0 },
        len: 0,
        capacity: 0,
        reservation: memory.reserve(128)?,
    };
    let _schema = memory.reserve(rtdb_columnar::ipc::schema_translation_bound(batch.schema_ref())?)?;
    super::write::write_stream_to(batch.schema_ref(), [batch], &mut output, memory)?;
    if step::is_whole(output.framing, output.len) {
        Ok(())
    } else {
        Err(invalid_receipt("Receipt IPC stream length differs from its framing"))
    }
}

struct DigestOutput<'a> {
    hash: &'a mut Sha256,
    prefix: Vec<u8>,
    framing: Framing,
    len: usize,
    capacity: usize,
    reservation: Arc<MemoryReservation>,
}

impl DigestOutput<'_> {
    /// Receipt admission keeps the buffered writer's growth checkpoints.
    fn admit(&mut self, written: usize) -> io::Result<()> {
        let len = step::extended(self.len, written).ok_or_else(exceeds)?;
        if step::outgrows(len, self.capacity) {
            (self.capacity, self.reservation) = reserve_growth(&self.reservation, self.capacity, len)
                .map_err(io::Error::other)?;
        }
        self.len = len;
        Ok(())
    }

    /// Holds the bytes of `bytes` that the frame up to `end` still lacks, and returns the rest.
    fn hold<'b>(&mut self, bytes: &'b [u8], end: usize) -> io::Result<&'b [u8]> {
        let count = step::taken(end, self.prefix.len(), bytes.len());
        self.prefix.try_reserve_exact(count).map_err(|error| {
            io::Error::other(Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, error.to_string()))
        })?;
        let (prefix, rest) = bytes.split_at(count);
        self.prefix.extend_from_slice(prefix);
        Ok(rest)
    }

    /// What follows the frame that is held now.
    fn next_framing(&mut self) -> io::Result<Framing> {
        match self.framing {
            Framing::Prefix { offset } => {
                let end = step::extended(offset, 8).ok_or_else(exceeds)?;
                let prefix = rtdb_columnar::ipc::framing::read_message_prefix(&mut within(&self.prefix, offset..end).map_err(io::Error::other)?)?
                    .filter(|prefix| step::prefix_is_valid(prefix.has_continuation(), prefix.metadata_length))
                    .ok_or_else(|| io::Error::other(invalid_receipt("Invalid receipt IPC frame prefix")))?;
                step::after_prefix(end, prefix.metadata_length as usize).ok_or_else(exceeds)
            }
            Framing::Metadata { start, end } => self.after_metadata(start, end),
            body @ Framing::Body { .. } => Ok(body),
        }
    }

    /// The digest begins with the length of the stream, which the first record batch tells.
    fn after_metadata(&mut self, start: usize, end: usize) -> io::Result<Framing> {
        let message = rtdb_arrow_ipc::root_as_message(within(&self.prefix, start..end).map_err(io::Error::other)?)
            .map_err(|error| io::Error::other(invalid_receipt(error.to_string())))?;
        let body_len = usize::try_from(message.bodyLength()).map_err(io::Error::other)?;
        let records = message.header_type() == rtdb_arrow_ipc::MessageHeader::RecordBatch;
        let next = step::after_message(end, body_len, records, super::canonical::EOS_MARKER.len()).ok_or_else(exceeds)?;
        if let Framing::Body { stream_len } = next {
            self.hash.update((stream_len as u64).to_be_bytes());
            self.hash.update(std::mem::take(&mut self.prefix));
        }
        Ok(next)
    }
}

impl Write for DigestOutput<'_> {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<usize> {
        let written = bytes.len();
        self.admit(written)?;
        while !bytes.is_empty() {
            let end = match step::frame_end(self.framing) {
                FrameEnd::At(end) => end,
                FrameEnd::Overflow => return Err(exceeds()),
                FrameEnd::Unheld => {
                    self.hash.update(bytes);
                    break;
                }
            };
            bytes = self.hold(bytes, end)?;
            if self.prefix.len() < end { break; }
            self.framing = self.next_framing()?;
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

pub fn decode(bytes: &Bytes, memory: &Arc<MemoryBudget>) -> Result<Vec<FundedBatch>> {
    Ok(OwnedStream::read_buffer(Buffer::from(bytes.clone()), memory)?.into_pages())
}

fn exceeds() -> io::Error { io::Error::other(overflow()) }
fn overflow() -> Anomaly { invalid_receipt("IPC allocation bound exceeds address space") }
fn invalid_receipt(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(rtdb_columnar::errors::INVALID_IPC, message) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_charges_cover_both_owners_and_the_shared_reservation_once() {
        let held = step::frame_table(3, 8, 16).unwrap();
        assert_eq!(held, 40);
        let dictionary = step::retained_frame(held, 7, 0, 4).unwrap();
        assert_eq!(dictionary, 55);
        assert_eq!(step::retained_frame(dictionary, 11, 12, 4), Some(86));
        assert_eq!(step::frame_table(usize::MAX, 2, 0), None);
        assert_eq!(step::frame_table(usize::MAX, 1, 1), None);
        assert_eq!(step::retained_frame(usize::MAX - 8, 0, 0, 4), Some(usize::MAX));
        assert_eq!(step::retained_frame(usize::MAX - 7, 0, 0, 4), None);
        assert_eq!(step::retained_frame(0, 0, 0, usize::MAX), None);
    }

    #[test]
    fn funded_encoder_reports_an_invalid_arrow_schema() {
        let memory = MemoryBudget::new(1 << 20);
        let mut encoder = Encoder::new(&Schema::empty(), &memory).unwrap();
        let schema = Arc::new(Schema::new(vec![
            arrow_schema::Field::new("value", DataType::Int64, false),
        ]));
        let error = encoder.batch(&RecordBatch::new_empty(schema), &memory, |_, _| ())
            .unwrap_err();
        assert_eq!(error.code, rtdb_columnar::errors::INVALID_ARROW);
    }

    #[test]
    fn ipc_output_falls_back_to_exact_growth_and_releases_failed_growth() {
        let memory = MemoryBudget::new((64 + 128) + (65 + 128));
        let mut output = Output::new(&memory, 64).unwrap();
        output.write_all(&[7]).unwrap();
        assert_eq!(memory.used_bytes(), 65 + 128);

        assert!(output.write_all(&[8]).is_err());
        assert_eq!(output.len(), 65);
        assert_eq!(output.data[64], 7);
        assert_eq!(memory.used_bytes(), 65 + 128);

        drop(output);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn batch_digest_matches_buffered_ipc_bytes_and_admission() {
        use arrow_array::{ArrayRef, DictionaryArray, Int8Array, StringArray, types::Int8Type};

        let dictionary = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), None, Some(1)]),
            Arc::new(StringArray::from(vec!["first", "second"])),
        ).unwrap();
        let payload = "x".repeat(16_384);
        let page = RecordBatch::try_from_iter([
            ("labels", Arc::new(dictionary) as ArrayRef),
            ("payload", Arc::new(StringArray::from(vec![Some(payload.as_str()), None, Some("tail")]))),
        ]).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let buffered = encode(page.schema_ref(), [&page], &memory).unwrap();
        let mut expected = Sha256::new();
        expected.update((buffered.as_slice().len() as u64).to_be_bytes());
        expected.update(buffered.as_slice());
        let expected = expected.finalize();

        let peak = memory.peak_bytes();
        let schema_bytes = rtdb_columnar::ipc::schema_translation_bound(page.schema_ref()).unwrap();
        for limit in [127, 128 + schema_bytes, peak - 1, peak] {
            let memory = MemoryBudget::new(limit);
            let buffered = encode(page.schema_ref(), [&page], &memory).map(drop);
            let mut actual = Sha256::new();
            match (buffered, hash_batch(&page, &memory, &mut actual)) {
                (Ok(()), Ok(())) => assert_eq!(actual.finalize(), expected),
                (Err(buffered), Err(streamed)) => {
                    assert_eq!(buffered.code, streamed.code);
                    assert_eq!(buffered.message, streamed.message);
                }
                (buffered, streamed) => panic!("budget {limit}: buffered {buffered:?}, streamed {streamed:?}"),
            }
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn a_batch_with_a_null_in_a_column_declared_without_nulls_is_refused() {
        use arrow_array::Int64Array;
        use arrow_schema::Field;

        let memory = MemoryBudget::new(1 << 20);
        let schema = |nullable| Schema::new(vec![Field::new("n", DataType::Int64, nullable)]);
        let page = |last| RecordBatch::try_new(Arc::new(schema(true)), vec![Arc::new(Int64Array::from(vec![Some(1), last]))]).unwrap();
        let encode = |last, nullable| {
            let declared = rtdb_columnar::conform_batch(FundedBatch::admit_raw(page(last), &memory).unwrap(), &schema(nullable), &memory).unwrap();
            Encoder::new(&schema(nullable), &memory).unwrap().declared_batch(&declared, &memory, |_, _| ()).map(|frames| frames.len())
        };
        assert_eq!(encode(Some(2), false).unwrap(), 1);
        assert_eq!(encode(None, true).unwrap(), 1);
        assert_eq!(encode(None, false).unwrap_err().code, crate::errors::NULL_IN_REQUIRED_COLUMN);
    }

    #[test]
    fn a_null_inside_a_struct_or_list_counts_where_a_row_shows_it() {
        use arrow_array::{Int64Array, ListArray, StructArray};
        use arrow_buffer::{NullBuffer, OffsetBuffer};

        let item = |nullable| Arc::new(Field::new("n", DataType::Int64, nullable));
        let cells = || Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef;
        let rows = |valid: Vec<bool>| StructArray::new(vec![item(true)].into(), vec![cells()], Some(NullBuffer::from(valid)));
        let declared = |ty| Field::new("c", ty, true);
        let required = declared(DataType::Struct(vec![item(false)].into()));
        assert!(breaks_declaration(&required, &rows(vec![true, true])));
        assert!(!breaks_declaration(&required, &rows(vec![true, false])), "the row of the null is null itself");
        assert!(!breaks_declaration(&declared(DataType::Struct(vec![item(true)].into())), &rows(vec![true, true])));

        let lists = |ends: Vec<usize>| ListArray::new(item(true), OffsetBuffer::from_lengths(ends), cells(), None);
        let required = declared(DataType::List(item(false)));
        assert!(breaks_declaration(&required, &lists(vec![1, 1])));
        assert!(!breaks_declaration(&required, &lists(vec![1, 0])), "no list shows the null");
        let large = |ends: Vec<usize>| arrow_array::LargeListArray::new(item(true), OffsetBuffer::from_lengths(ends), cells(), None);
        let required = declared(DataType::LargeList(item(false)));
        assert!(breaks_declaration(&required, &large(vec![1, 1])));
        assert!(!breaks_declaration(&required, &large(vec![1, 0])));
    }

    #[test]
    fn a_null_inside_a_map_or_a_union_leg_counts_where_a_row_shows_it() {
        use arrow_array::{Int64Array, MapArray, StringArray, StructArray, UnionArray};
        use arrow_buffer::OffsetBuffer;
        use arrow_schema::{UnionFields, UnionMode};

        let declared = |ty| Field::new("c", ty, true);
        let entry = |nullable| Arc::new(Field::new("entries", DataType::Struct(vec![
            Field::new("key", DataType::Int64, false), Field::new("value", DataType::Int64, nullable),
        ].into()), false));
        let DataType::Struct(fields) = entry(true).data_type().clone() else { panic!("the entries are a struct") };
        let cells = || StructArray::new(fields.clone(), vec![
            Arc::new(Int64Array::from(vec![1, 2])), Arc::new(Int64Array::from(vec![Some(1), None])),
        ], None);
        let maps = |ends: Vec<usize>| MapArray::new(entry(true), OffsetBuffer::from_lengths(ends), cells(), None, false);
        let required = declared(DataType::Map(entry(false), false));
        assert!(breaks_declaration(&required, &maps(vec![1, 1])));
        assert!(!breaks_declaration(&required, &maps(vec![1, 0])), "no map shows the null");
        assert!(!breaks_declaration(&declared(DataType::Map(entry(true), false)), &maps(vec![1, 1])));

        let legs = |nullable| UnionFields::try_new([0, 1], [Field::new("n", DataType::Int64, nullable), Field::new("s", DataType::Utf8, false)]).unwrap();
        let union = |places: Vec<i32>| {
            let ids = places.iter().map(|place| i8::from(*place < 0)).collect::<Vec<_>>();
            let places = places.into_iter().map(|place| place.max(0)).collect::<Vec<_>>();
            UnionArray::try_new(legs(true), ids.into(), Some(places.into()), vec![
                Arc::new(Int64Array::from(vec![Some(1), None])), Arc::new(StringArray::from(vec!["a"])),
            ]).unwrap()
        };
        let required = declared(DataType::Union(legs(false), UnionMode::Dense));
        assert!(breaks_declaration(&required, &union(vec![0, 1])));
        assert!(!breaks_declaration(&required, &union(vec![0, -1])), "no row takes the null of the leg");
        assert!(!breaks_declaration(&declared(DataType::Union(legs(true), UnionMode::Dense)), &union(vec![0, 1])));
    }

    #[test]
    fn replay_ipc_buffers_keep_the_source_allocation_and_its_charge() {
        use arrow_array::Int64Array;
        use arrow_schema::{DataType, Field};

        let memory = MemoryBudget::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![7, -4]))]).unwrap();
        let bytes = encode(batch.schema_ref(), [&batch], &memory).unwrap();
        let input_charge = memory.used_bytes();
        let inside = bytes.as_slice().as_ptr() as usize..bytes.as_slice().as_ptr() as usize + bytes.as_slice().len();
        let bytes = bytes.into_bytes();
        let pages = decode(&bytes, &memory).unwrap();
        let reencoded = super::super::write_stream_to(batch.schema_ref(), pages.iter().map(FundedBatch::as_record_batch), Vec::new(), &memory).unwrap();
        assert_eq!(bytes.as_ref(), reencoded.as_slice());

        let values = Arc::clone(pages[0].as_record_batch().column(0));
        let both_charges = memory.used_bytes();

        drop((pages, bytes));
        let values_view = values.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(inside.contains(&(values_view.values().as_ptr() as usize)));
        assert_eq!(values_view.values().as_ref(), &[7, -4]);
        assert!(both_charges > input_charge);
        assert!(memory.used_bytes() >= input_charge);
        assert!(memory.used_bytes() < both_charges);
        drop(values);
        assert_eq!(memory.used_bytes(), 0);
    }
}

fn reserve_batch(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    let payload = allocation_mul(batch.get_array_memory_size(), 4)?;
    let schema = rtdb_columnar::arguments::schema_bound(batch.schema().as_ref())?;
    memory.reserve(allocation_add(payload, schema)?)
}

struct EncodedIpcBytes {
    bytes: Vec<u8>,
    _reservation: Arc<std::sync::OnceLock<MemoryReservation>>,
}

impl AsRef<[u8]> for EncodedIpcBytes {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

/// Encodes independently deliverable IPC batches and retains their allocation charge in the output buffers.
pub struct Encoder {
    schema: SchemaRef,
    _reservation: Arc<MemoryReservation>,
    dictionary_count: usize,
    compression: CompressionContext,
}
impl Encoder {
    pub fn new(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(rtdb_columnar::arguments::schema_bound(schema)?)?;
        let dictionary_count = schema.flattened_fields().iter()
            .filter(|field| matches!(field.data_type(), DataType::Dictionary(..))).count();
        Ok(Self {
            schema: Arc::new(schema.clone()),
            _reservation: reservation,
            dictionary_count,
            compression: CompressionContext::default(),
        })
    }

    pub fn batch<T>(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>, wrap: impl FnMut(Bytes, Bytes) -> T) -> Result<Vec<T>> {
        if batch.schema().as_ref() != self.schema.as_ref() { return Err(invalid("Arrow IPC batch schema differs from its declared schema")); }
        self.encode_reserved(batch, reserve_batch(batch, memory)?, wrap)
    }

    pub fn declared_batch<T>(&mut self, batch: &rtdb_columnar::DeclaredBatch, memory: &Arc<MemoryBudget>, wrap: impl FnMut(Bytes, Bytes) -> T) -> Result<Vec<T>> {
        if batch.declared_schema().as_ref() != self.schema.as_ref() { return Err(invalid("Arrow IPC batch schema differs from its declared schema")); }
        check_declared_nulls(batch)?;
        self.encode_reserved(batch.batch(), reserve_batch(batch.batch(), memory)?, wrap)
    }

    pub fn reserved_singleton<T>(&mut self, batch: RecordBatch, charge: Arc<MemoryReservation>, bound: usize, wrap: impl FnMut(Bytes, Bytes) -> T) -> Result<Vec<T>> {
        if batch.schema().as_ref() != self.schema.as_ref() { return Err(invalid("Arrow IPC batch schema differs from its declared schema")); }
        if !step::covers(charge.bytes(), bound) { return Err(invalid("Arrow IPC batch exceeds its reservation")); }
        self.encode_reserved(batch, charge, wrap)
    }

    fn encode_reserved<T>(
        &mut self,
        batch: impl std::borrow::Borrow<RecordBatch>,
        charge: Arc<MemoryReservation>,
        mut wrap: impl FnMut(Bytes, Bytes) -> T,
    ) -> Result<Vec<T>> {
        use std::{mem::size_of, sync::OnceLock};

        let mut charge = Arc::try_unwrap(charge)
            .map_err(|_| Anomaly::from_code(crate::errors::BYTE_RESERVATION, "Arrow IPC encoding requires an exclusive reservation"))?;
        let (dictionaries, data) = super::write::encode_stream_batch(
            batch.borrow(), self.dictionary_count, &IpcWriteOptions::default(), &mut self.compression, charge.budget(),
        )?;
        drop(batch);

        let reservation = Arc::new(OnceLock::new());
        let mut frames = Vec::with_capacity(allocation_add(dictionaries.len(), 1)?);
        let bytes_owner = size_of::<EncodedIpcBytes>() + size_of::<usize>();
        let reservation_owner = size_of::<OnceLock<MemoryReservation>>() + 2 * size_of::<usize>();
        let mut retained = addressable(step::frame_table(frames.capacity(), size_of::<T>(), reservation_owner))?;
        for encoded in dictionaries.into_iter().chain(std::iter::once(data)) {
            retained = addressable(step::retained_frame(
                retained, encoded.ipc_message.capacity(), encoded.arrow_data.capacity(), bytes_owner,
            ))?;
            frames.push(wrap(
                Bytes::from_owner(EncodedIpcBytes {
                    bytes: encoded.ipc_message,
                    _reservation: Arc::clone(&reservation),
                }),
                Bytes::from_owner(EncodedIpcBytes {
                    bytes: encoded.arrow_data,
                    _reservation: Arc::clone(&reservation),
                }),
            ));
        }
        charge.settle_to(retained)?;
        reservation.set(charge)
            .map_err(|_| Anomaly::from_code(crate::errors::BYTE_RESERVATION, "Arrow IPC output already has a reservation"))?;
        Ok(frames)
    }
}
