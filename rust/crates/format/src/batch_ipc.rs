use std::{collections::{BTreeMap, BTreeSet}, io::{self, Write}, mem::size_of, ops::Range, sync::{Arc, RwLock}};

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use rtdb_arrow_ipc::{MetadataVersion, writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions, write_message}};
use arrow_schema::{ArrowError, DataType, Field as ArrowField, Fields, Metadata, Schema as ArrowSchema};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_ipc::fragment::FragmentBytes;
use sha2::{Digest, Sha256};
use rtdb_ipc::{OwnedStream, RecordSpans, funded::sole_grant, zeros};
use {rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result}, rtdb_storage_encoding::logical::LogicalType};

use rtdb_columnar::{Column, ColumnBatch, FundedBatch, compact_arrow_rows, fragment_column, nested_layout};
use rtdb_storage_encoding::column_type::ColumnTree;

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(code, message.to_string())
}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frames;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fragment;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod ipc_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod run_limit;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod schema_text;
mod slice;

use self::{run_limit::most_rows, schema_text::schema_text};

const COLUMN_KEY: &str = "rtdb.fragment.column";
const NAME_KEY: &str = "rtdb.fragment.name";
const LOGICAL_KEY: &str = "rtdb.fragment.logical";
const IPC_ALIGNMENT: usize = 64;
const COMPACT_IPC_ALIGNMENT: usize = 8;
const _: () = assert!(u32::from_le_bytes(*b"RTCS") == frames::MAGIC);
const COMPACT_SCHEMA_DOMAIN: &[u8] = b"rtdb/batch-ipc-schema/v1\0";
use rtdb_columnar::ipc::framing::END_OF_STREAM as IPC_END;
const _: () = assert!(IPC_END.len() == fragment::END);

/// Compact 128-bit content-addressed identifier for a canonical wire Arrow schema.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct SchemaId(pub [u8; 16]);

impl SchemaId {
    pub const fn as_bytes(&self) -> &[u8; 16] { &self.0 }
}

/// A pre-registered canonical wire schema ready for compact Schema-ID batch encoding and decoding.
#[derive(Clone, Debug)]
pub struct RegisteredSchema {
    id: SchemaId,
    wire_schema: Arc<ArrowSchema>,
    decoded_schema: Arc<ArrowSchema>,
    schema_ipc_bytes: Bytes,
    dictionary_count: usize,
    column_layouts: Arc<[(Arc<ArrowField>, Option<LogicalType>)]>,
}

impl RegisteredSchema {
    pub fn id(&self) -> SchemaId { self.id }
    pub fn wire_schema(&self) -> &Arc<ArrowSchema> { &self.wire_schema }
    pub fn decoded_schema(&self) -> &Arc<ArrowSchema> { &self.decoded_schema }
    pub fn schema_ipc_bytes(&self) -> &[u8] { &self.schema_ipc_bytes }
    pub fn dictionary_count(&self) -> usize { self.dictionary_count }

    fn from_wire_schema(wire_schema: &Arc<ArrowSchema>) -> Result<Self> {
        let column_layouts = parse_wire_column_layouts(wire_schema, crate::errors::FRAGMENT_ENCODE)?;
        let options = compact_ipc_write_options()?;
        let mut tracker = DictionaryTracker::new(false);
        let encoded = rtdb_ipc::encode_schema_message(wire_schema, &mut tracker, &options)?;
        let dictionary_count = tracker.dict_id().len();
        let decoded_raw = rtdb_ipc::read_schema_header(&encoded.ipc_message)
            .map_err(|error| invalid(crate::errors::FRAGMENT_ENCODE, error))?;
        let id = canonical_schema_id(&decoded_raw)?;
        Ok(Self {
            id,
            wire_schema: Arc::clone(wire_schema),
            decoded_schema: Arc::new(decoded_raw),
            schema_ipc_bytes: Bytes::from(encoded.ipc_message),
            dictionary_count,
            column_layouts,
        })
    }

    fn from_schema_message(schema_ipc_bytes: &[u8]) -> Result<Self> {
        let decoded_raw = rtdb_ipc::read_schema_header(schema_ipc_bytes).map_err(fragment_decode_error)?;
        let column_layouts = parse_wire_column_layouts(&decoded_raw, crate::errors::FRAGMENT_DECODE)?;
        let id = canonical_schema_id(&decoded_raw)?;
        let dictionary_count = count_dictionary_fields(&decoded_raw);
        let decoded_schema = Arc::new(decoded_raw);
        Ok(Self {
            id,
            wire_schema: Arc::clone(&decoded_schema),
            decoded_schema,
            schema_ipc_bytes: Bytes::copy_from_slice(schema_ipc_bytes),
            dictionary_count,
            column_layouts,
        })
    }

    fn matches_arrow_batch(&self, batch: &ColumnBatch) -> bool {
        if !ipc_step::schema_column_count_matches(batch.columns.len(), self.column_layouts.len()) {
            return false;
        }
        batch.columns.iter().zip(self.column_layouts.iter()).all(|(column, (expected_field, expected_logical))| {
            matches!(
                column,
                Column::Arrow { array, field, logical }
                    if ipc_step::schema_column_matches(
                        array.len(), batch.len, field.as_ref() == expected_field.as_ref(), logical == expected_logical,
                    )
            )
        })
    }
}

fn parse_wire_column_layouts(
    schema: &ArrowSchema,
    code: rtdb_value::error::Code,
) -> Result<Arc<[(Arc<ArrowField>, Option<LogicalType>)]>> {
    let mut layouts = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        if field.metadata().get(COLUMN_KEY).map(String::as_str) != Some("arrow") {
            return Err(invalid(code.clone(), "A fragment column has no Arrow encoding"));
        }
        let mut metadata = field.metadata().clone();
        metadata.remove(COLUMN_KEY);
        let name = metadata.remove(NAME_KEY)
            .ok_or_else(|| invalid(code.clone(), "A fragment column has no name"))?;
        let logical = metadata.remove(LOGICAL_KEY)
            .map(|value| serde_json::from_str::<LogicalType>(&value))
            .transpose()
            .map_err(|error| invalid(code.clone(), error))?;
        let plain = Arc::new(field.as_ref().clone().with_name(name).with_metadata(metadata));
        layouts.push((plain, logical));
    }
    Ok(layouts.into())
}

/// Resolves compact batch `SchemaId`s back to their canonical wire schemas during decode/replay.
pub trait SchemaResolver: Send + Sync {
    fn resolve(&self, id: SchemaId) -> Option<Arc<RegisteredSchema>>;

    /// Records a schema learned from an inline `DEF` frame so subsequent
    /// WAL frames decoded separately against the same resolver can resolve a `REF`.
    fn register(&self, _schema: Arc<RegisteredSchema>) {}
}

struct EmptySchemaResolver;

impl SchemaResolver for EmptySchemaResolver {
    fn resolve(&self, _id: SchemaId) -> Option<Arc<RegisteredSchema>> { None }
}

/// Thread-safe schema dictionary for compact Schema-ID batch framing, keyed by canonical schema digest
/// and optionally indexed by `(table_id, schema_version)`.
#[derive(Default)]
pub struct SchemaRegistry {
    inner: RwLock<RegistryState>,
}

#[derive(Default)]
struct RegistryState {
    by_id: BTreeMap<SchemaId, Arc<RegisteredSchema>>,
    /// By the two parts of a wire schema, which are ordered where the whole is not.
    by_schema: BTreeMap<Fields, BTreeMap<Metadata, Arc<RegisteredSchema>>>,
    by_table: BTreeMap<(u64, u64), Arc<RegisteredSchema>>,
}

impl SchemaRegistry {
    pub fn new() -> Self { Self::default() }

    /// Registers a canonical wire schema (fast-path cache hit skips Flatbuffers encoding completely).
    pub fn register_wire_schema(&self, wire_schema: &Arc<ArrowSchema>) -> Result<Arc<RegisteredSchema>> {
        if let Ok(state) = self.inner.read()
            && let Some(existing) = state.by_schema.get(&wire_schema.fields).and_then(|by_metadata| by_metadata.get(&wire_schema.metadata))
        {
            return Ok(Arc::clone(existing));
        }
        let registered = Arc::new(RegisteredSchema::from_wire_schema(wire_schema)?);
        let mut state = self.inner.write().map_err(|_| invalid(crate::errors::FRAGMENT_ENCODE, "Schema registry lock poisoned"))?;
        let canonical = state.by_id.entry(registered.id).or_insert_with(|| Arc::clone(&registered));
        let canonical = Arc::clone(canonical);
        state.by_schema.entry(wire_schema.fields.clone()).or_default()
            .entry(wire_schema.metadata.clone()).or_insert_with(|| Arc::clone(&canonical));
        Ok(canonical)
    }

    /// Registers a wire schema and associates it with `(table_id, schema_version)`.
    pub fn register_table_schema(&self, table_id: u64, schema_version: u64, wire_schema: &Arc<ArrowSchema>) -> Result<Arc<RegisteredSchema>> {
        let registered = self.register_wire_schema(wire_schema)?;
        let mut state = self.inner.write().map_err(|_| invalid(crate::errors::FRAGMENT_ENCODE, "Schema registry lock poisoned"))?;
        state.by_table.insert((table_id, schema_version), Arc::clone(&registered));
        Ok(registered)
    }

    /// Looks up the schema registered for `(table_id, schema_version)`.
    pub fn resolve_table_schema(&self, table_id: u64, schema_version: u64) -> Option<Arc<RegisteredSchema>> {
        self.inner.read().ok()?.by_table.get(&(table_id, schema_version)).cloned()
    }

    /// Inserts an already-validated [`RegisteredSchema`] (e.g. learned from an inline `DEF` frame).
    pub fn register_decoded(&self, schema: Arc<RegisteredSchema>) {
        if let Ok(state) = self.inner.read()
            && state.by_id.contains_key(&schema.id)
        {
            return;
        }
        if let Ok(mut state) = self.inner.write() {
            let canonical = Arc::clone(state.by_id.entry(schema.id).or_insert_with(|| Arc::clone(&schema)));
            state.by_schema.entry(canonical.wire_schema.fields.clone()).or_default()
                .entry(canonical.wire_schema.metadata.clone()).or_insert(canonical);
        }
    }

    pub fn get(&self, id: SchemaId) -> Option<Arc<RegisteredSchema>> {
        self.inner.read().ok()?.by_id.get(&id).cloned()
    }

    pub fn len(&self) -> usize {
        self.inner.read().map_or(0, |state| state.by_id.len())
    }

    pub fn is_empty(&self) -> bool { self.len() == 0 }
}

impl SchemaResolver for SchemaRegistry {
    fn resolve(&self, id: SchemaId) -> Option<Arc<RegisteredSchema>> { self.get(id) }

    fn register(&self, schema: Arc<RegisteredSchema>) { self.register_decoded(schema); }
}

impl SchemaResolver for Arc<SchemaRegistry> {
    fn resolve(&self, id: SchemaId) -> Option<Arc<RegisteredSchema>> { self.get(id) }

    fn register(&self, schema: Arc<RegisteredSchema>) { self.register_decoded(schema); }
}

/// The first half of the SHA-256 of [`schema_text()`].
pub fn canonical_schema_id(schema: &ArrowSchema) -> Result<SchemaId> {
    let text = ColumnTree::of_schema(schema).and_then(|schema| schema_text(&schema))
        .ok_or_else(|| invalid(crate::errors::FRAGMENT_ENCODE, "A column of the schema has a type that no Arrow column has"))?;
    let mut hasher = Sha256::new();
    hasher.update(COMPACT_SCHEMA_DOMAIN);
    hasher.update(&text);
    let mut id = [0u8; 16];
    for (to, from) in id.iter_mut().zip(hasher.finalize()) { *to = from; }
    Ok(SchemaId(id))
}

fn count_dictionary_fields(schema: &ArrowSchema) -> usize {
    fn count_type(ty: &DataType) -> usize {
        match ty {
            DataType::Dictionary(_, value) => 1 + count_type(value),
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _)
            | DataType::ListView(f) | DataType::LargeListView(f) | DataType::Map(f, _) => count_type(f.data_type()),
            DataType::Struct(fields) => fields.iter().map(|f| count_type(f.data_type())).sum(),
            DataType::Union(fields, _) => fields.iter().map(|(_, f)| count_type(f.data_type())).sum(),
            DataType::RunEndEncoded(ends, values) => count_type(ends.data_type()) + count_type(values.data_type()),
            _ => 0,
        }
    }
    schema.fields().iter().map(|f| count_type(f.data_type())).sum()
}

fn compact_ipc_write_options() -> Result<IpcWriteOptions> {
    IpcWriteOptions::try_new(COMPACT_IPC_ALIGNMENT, false, MetadataVersion::V5).map_err(fragment_arrow_error)
}

fn wire_field(position: usize, field: &ArrowField, logical: Option<&LogicalType>) -> Result<Arc<ArrowField>> {
    let mut metadata = field.metadata().clone();
    metadata.insert(COLUMN_KEY, "arrow");
    metadata.insert(NAME_KEY, field.name().clone());
    if let Some(logical) = logical {
        metadata.insert(LOGICAL_KEY, serde_json::to_string(logical).map_err(|error| invalid(crate::errors::FRAGMENT_ENCODE, error))?);
    }
    Ok(Arc::new(field.clone().with_name(format!("c{position}")).with_metadata(metadata)))
}

/// Keep the encoding's memory reservation with the immutable buffer until its last reader drops it.
pub fn encode_buffer<T>(
    memory: &Arc<MemoryBudget>,
    encode: impl FnOnce(&mut FragmentBytes) -> Result<T>,
) -> Result<(Buffer, T)> {
    let mut out = FragmentBytes::new(memory);
    let result = encode(&mut out)?;
    Ok((out.into_ipc_buffer(), result))
}

/// Appends length-prefixed Arrow IPC streams in scan order, splitting where selected vectors require different schemas
/// and where a frame would outgrow the run ends of a run-end column it copies.
pub fn encode_batch(batch: &ColumnBatch, memory: &Arc<MemoryBudget>, out: &mut FragmentBytes) -> Result<()> {
    for_each_frame_range(batch, memory, |rows| append_frame(batch, rows, memory, out))
}

/// Appends compact Schema-ID framed batches without repeating the Arrow IPC Flatbuffers `Schema` message.
/// Registers each frame's wire schema in `registry` (cache hit skips `encode_schema_message` completely)
/// and emits `("RTCS", version, REF, schema_id, ipc_record_batch_messages, IPC_END)`.
pub fn encode_batch_compact(
    batch: &ColumnBatch,
    registry: &SchemaRegistry,
    memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<Vec<SchemaId>> {
    let mut ids = Vec::new();
    for_each_frame_range(batch, memory, |rows| {
        let id = append_compact_frame(batch, rows, registry, None, memory, out)?;
        ids.push(id);
        Ok(())
    })?;
    Ok(ids)
}

/// Fast-path compact encoder when the caller already holds the [`RegisteredSchema`] (e.g. from
/// `SchemaRegistry::resolve_table_schema`), bypassing `wire_field` JSON serialization, `ArrowSchema`
/// construction, and registry locking on every batch.
pub fn encode_batch_with_registered_schema(
    batch: &ColumnBatch,
    registered: &RegisteredSchema,
    memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<()> {
    encode_batch_with_registered_schema_inner(batch, registered, None, memory, out)
}

/// Fast-path self-contained compact stream encoder when the caller already holds the [`RegisteredSchema`]:
/// emits an inline `DEF` frame the first time `registered.id()` appears in `emitted`, and a compact
/// 24-byte `REF` frame on every subsequent batch in the same stream/segment.
pub fn encode_batch_with_registered_schema_stream(
    batch: &ColumnBatch,
    registered: &RegisteredSchema,
    emitted: &mut BTreeSet<SchemaId>,
    memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<()> {
    let inline = ipc_step::inline_schema_needed(Some(emitted.contains(&registered.id)))
        .then_some(registered.schema_ipc_bytes.as_ref());
    encode_batch_with_registered_schema_inner(batch, registered, inline, memory, out)?;
    emitted.insert(registered.id);
    Ok(())
}

fn encode_batch_with_registered_schema_inner(
    batch: &ColumnBatch,
    registered: &RegisteredSchema,
    inline_schema: Option<&[u8]>,
    memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<()> {
    if !registered.matches_arrow_batch(batch) {
        return Err(invalid(crate::errors::FRAGMENT_ENCODE, "Batch columns differ from the registered schema"));
    }
    let prefix = out.as_slice().len();
    let result = (|| -> Result<()> {
        let mut arrays = Vec::with_capacity(batch.columns.len());
        for column in &batch.columns {
            let Column::Arrow { array, .. } = column else {
                return Err(invalid(crate::errors::FRAGMENT_ENCODE, "Registered schema fast path requires packed Arrow columns"));
            };
            arrays.push(Arc::clone(array));
        }
        let record = RecordBatch::try_new_with_options(
            Arc::clone(&registered.wire_schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(batch.len)),
        ).map_err(|error| invalid(crate::errors::FRAGMENT_ENCODE, error))?;
        let mut slice_bodies = vec![None; batch.columns.len()];
        let mut reservations = Vec::new();
        let record = clear_record(record, &mut slice_bodies, &mut reservations, memory)?;
        write_compact_record(&record, &slice_bodies, registered, inline_schema, memory, out)
    })();
    if let Some(length) = ipc_step::frame_rollback(prefix, result.is_err()) { out.truncate(length); }
    result
}

/// Returns whether a length-prefixed batch IPC buffer begins with a compact `DEF` frame.
pub fn is_compact_def_frame(bytes: &[u8]) -> bool {
    frames::begins_with(bytes, frames::DEFINITION)
}

/// Returns whether a length-prefixed batch IPC buffer begins with a compact `REF` frame.
pub fn is_compact_ref_frame(bytes: &[u8]) -> bool {
    frames::begins_with(bytes, frames::REFERENCE)
}

/// Appends self-contained compact Schema-ID framed batches: the first time a `SchemaId` appears in `emitted`,
/// an inline schema-definition frame (`DEF`) is written; every subsequent frame with that schema emits a
/// 24-byte reference frame (`REF`) with no `Schema` message.
pub fn encode_batch_compact_stream(
    batch: &ColumnBatch,
    emitted: &mut BTreeSet<SchemaId>,
    registry: &SchemaRegistry,
    memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<Vec<SchemaId>> {
    let mut ids = Vec::new();
    for_each_frame_range(batch, memory, |rows| {
        let id = append_compact_frame(batch, rows, registry, Some(emitted), memory, out)?;
        ids.push(id);
        Ok(())
    })?;
    Ok(ids)
}

fn selected_frame_limit(batch: &ColumnBatch, boundaries: &mut [bool]) -> Result<usize> {
    // Rows selected from several run-end sources are copied into one run-end array, whose run ends must hold its length.
    let mut frame_rows = usize::MAX;
    for column in &batch.columns {
        let Column::Selected(selected) = column else { continue; };
        selected.fragment_boundaries(boundaries);
        for (_, field, _) in selected.source_layouts() {
            let column = ColumnTree::of(field)
                .ok_or_else(|| invalid(crate::errors::FRAGMENT_ENCODE, "A selected column has a type that no Arrow column has"))?;
            frame_rows = ipc_step::narrow_frame_limit(frame_rows, most_rows(&column));
        }
    }
    Ok(frame_rows)
}

fn for_each_frame_range(
    batch: &ColumnBatch,
    memory: &Arc<MemoryBudget>,
    mut emit: impl FnMut(Range<usize>) -> Result<()>,
) -> Result<()> {
    let has_selected = batch.columns.iter().any(|column| matches!(column, Column::Selected(_)));
    if matches!(ipc_step::frame_range_mode(batch.len, has_selected), ipc_step::FrameRangeMode::SingleFrame) {
        return emit(0..batch.len);
    }
    let _reservation = memory.reserve(batch.len)?;
    let mut boundaries = vec![false; batch.len];
    let frame_rows = selected_frame_limit(batch, &mut boundaries)?;
    let mut frames = fragment::Frames::of(&boundaries, frame_rows);
    while let Some(rows) = frames.next_frame() { emit(rows)?; }
    Ok(())
}

/// Appends one frame, leaving `out` as it was if the frame fails.
fn append_frame(batch: &ColumnBatch, rows: Range<usize>, memory: &Arc<MemoryBudget>, out: &mut FragmentBytes) -> Result<()> {
    let prefix = out.as_slice().len();
    let result = encode_frame(batch, rows, memory, out);
    if let Some(length) = ipc_step::frame_rollback(prefix, result.is_err()) { out.truncate(length); }
    result
}

fn fragment_io(error: io::Error) -> Anomaly {
    error.get_ref().and_then(|cause| cause.downcast_ref::<Anomaly>()).cloned()
        .unwrap_or_else(|| invalid(crate::errors::FRAGMENT_ENCODE, error))
}

fn fragment_arrow_error(error: ArrowError) -> Anomaly {
    match error {
        ArrowError::IoError(_, error) => fragment_io(error),
        error => invalid(crate::errors::FRAGMENT_ENCODE, error),
    }
}

fn frame_slice(array: &ArrayRef, field: &ArrowField, rows: Range<usize>, memory: &Arc<MemoryBudget>,
    reservations: &mut Vec<Arc<MemoryReservation>>) -> Option<(ArrayRef, Option<usize>)> {
    match ipc_step::slice_strategy(rows.len(), array.len(), nested_layout(array.data_type())) {
        ipc_step::SliceStrategy::WholeArray => Some((Arc::clone(array), None)),
        ipc_step::SliceStrategy::ZeroCopySlice => Some((array.slice(rows.start, rows.len()), None)),
        ipc_step::SliceStrategy::CompactNested => {
            let (array, reservation, body) = slice::prepare(array.as_ref(), field, rows, memory)?;
            reservations.push(reservation);
            Some((array, Some(body)))
        }
    }
}

struct PreparedFrame {
    record: RecordBatch,
    slice_bodies: Vec<Option<usize>>,
    _reservations: Vec<Arc<MemoryReservation>>,
}

fn prepare_frame_column(
    column: &Column,
    batch_len: usize,
    rows: Range<usize>,
    memory: &Arc<MemoryBudget>,
    reservations: &mut Vec<Arc<MemoryReservation>>,
) -> Result<(ArrayRef, Arc<ArrowField>, Option<LogicalType>, Option<usize>)> {
    match column {
        Column::Arrow { array, field, logical } if array.len() == batch_len => {
            let (array, body) = if let Some(slice) = frame_slice(array, field, rows.clone(), memory, reservations) {
                slice
            } else {
                let (compact, reservation) = compact_arrow_rows(array.as_ref(), field, rows, memory)?;
                reservations.push(reservation);
                (compact, None)
            };
            Ok((array, Arc::clone(field), logical.clone(), body))
        }
        Column::Selected(selected) => {
            if let Some(((source, field, logical), source_rows)) = selected.fragment_source(rows.clone())
                && let Some((array, body)) = frame_slice(&source, &field, source_rows, memory, reservations) {
                Ok((array, field, logical, body))
            } else {
                let ((array, field, logical), reservation) = selected.fragment_vector(rows, memory)?;
                reservations.push(reservation);
                Ok((array, field, logical, None))
            }
        }
        _ => Err(invalid(crate::errors::FRAGMENT_ENCODE, "Fragment column lacks its packed Arrow vector")),
    }
}

fn prepare_frame_record(batch: &ColumnBatch, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<PreparedFrame> {
    let mut reservations = Vec::new();
    let mut fields = Vec::with_capacity(batch.columns.len());
    let mut arrays = Vec::with_capacity(batch.columns.len());
    let mut slice_bodies = Vec::with_capacity(batch.columns.len());
    for (position, column) in batch.columns.iter().enumerate() {
        let (array, field, logical, body) = prepare_frame_column(column, batch.len, rows.clone(), memory, &mut reservations)?;
        fields.push(wire_field(position, &field, logical.as_ref())?);
        arrays.push(array);
        slice_bodies.push(body);
    }
    let schema = Arc::new(ArrowSchema::new(fields));
    let record = RecordBatch::try_new_with_options(Arc::clone(&schema), arrays, &RecordBatchOptions::new().with_row_count(Some(rows.len()))).map_err(|error| invalid(crate::errors::FRAGMENT_ENCODE, error))?;
    let record = clear_record(record, &mut slice_bodies, &mut reservations, memory)?;
    Ok(PreparedFrame { record, slice_bodies, _reservations: reservations })
}

/// The record with nothing in its buffers but its rows. The size that was known of a slice is not that of its copy.
fn clear_record(record: RecordBatch, slice_bodies: &mut [Option<usize>], reservations: &mut Vec<Arc<MemoryReservation>>,
    memory: &Arc<MemoryBudget>) -> Result<RecordBatch> {
    let Some((clear, charges)) = rtdb_columnar::rows_only_within(&record, memory)? else { return Ok(record); };
    for ((before, after), body) in record.columns().iter().zip(clear.columns()).zip(slice_bodies) {
        *body = ipc_step::retained_slice_body(*body, Arc::ptr_eq(before, after));
    }
    reservations.extend(charges);
    Ok(clear)
}

fn encode_frame(batch: &ColumnBatch, rows: Range<usize>, memory: &Arc<MemoryBudget>, out: &mut FragmentBytes) -> Result<()> {
    let PreparedFrame { record, slice_bodies, _reservations } = prepare_frame_record(batch, rows, memory)?;
    let schema = record.schema();
    let options = IpcWriteOptions::try_new(IPC_ALIGNMENT, false, MetadataVersion::V5).map_err(fragment_arrow_error)?;
    if try_write_spanned_frame(&record, &options, memory, out)? { return Ok(()); }

    let schema_bound = rtdb_columnar::ipc::schema_translation_bound(&schema)?;
    let scratch = record.columns().iter().zip(slice_bodies).try_fold(schema_bound, |bound, (array, body)| {
        let bytes = match body {
            Some(bytes) => bytes,
            None => array.to_data().get_slice_memory_size().map_err(|error| invalid(crate::errors::FRAGMENT_ENCODE, error))?,
        };
        ipc_step::scratch_bound_step(bound, bytes)
            .ok_or_else(|| invalid(crate::errors::FRAGMENT_ENCODE, "IPC allocation bound overflow"))
    })?;
    let _encoding = memory.reserve(scratch)?;
    let prefix = out.as_slice().len();
    out.write_all(&[0; 8]).map_err(fragment_io)?;
    let mut tracker = DictionaryTracker::new(false);
    let header = rtdb_ipc::encode_schema_message(&schema, &mut tracker, &options)?;
    write_message(&mut *out, header, &options).map_err(fragment_arrow_error)?;
    let (dictionaries, page) = IpcDataGenerator::default().encode(
        &record, &mut tracker, &options, &mut CompressionContext::default(),
    ).map_err(fragment_arrow_error)?;
    for message in dictionaries.into_iter().chain([page]) {
        write_message(&mut *out, message, &options).map_err(fragment_arrow_error)?;
    }
    out.write_all(&IPC_END).map_err(fragment_io)?;
    close_fragment(out, prefix)
}

/// Writes the length of the fragment that follows the eight bytes left open at `prefix`.
fn close_fragment(out: &mut FragmentBytes, prefix: usize) -> Result<()> {
    let open = out.as_mut_slice().get_mut(prefix..).and_then(|rest| rest.split_first_chunk_mut::<8>());
    let (length, frame) = open.ok_or_else(|| invalid(crate::errors::FRAGMENT_ENCODE, "The fragment has no length prefix"))?;
    *length = fragment::length_prefix(frame.len());
    Ok(())
}

/// Appends one compact frame, leaving `out` unchanged if encoding or memory admission fails.
fn append_compact_frame(
    batch: &ColumnBatch,
    rows: Range<usize>,
    registry: &SchemaRegistry,
    emitted: Option<&mut BTreeSet<SchemaId>>,
    memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<SchemaId> {
    let prefix = out.as_slice().len();
    let result = encode_compact_frame(batch, rows, registry, emitted, memory, out);
    if let Some(length) = ipc_step::frame_rollback(prefix, result.is_err()) { out.truncate(length); }
    result
}

fn write_compact_header(out: &mut FragmentBytes, id: SchemaId, inline_schema: Option<&[u8]>) -> io::Result<()> {
    let length = inline_schema.map(|schema| u32::try_from(schema.len())).transpose()
        .map_err(|_| io::Error::other("Schema message exceeds u32"))?;
    out.write_all(&frames::write_head(id.as_bytes(), length))?;
    if let Some(schema) = inline_schema {
        out.write_all(schema)?;
        let gap = frames::gap(schema.len());
        if gap != 0 { out.write_all(zeros(gap))?; }
    }
    Ok(())
}

fn encode_compact_frame(
    batch: &ColumnBatch,
    rows: Range<usize>,
    registry: &SchemaRegistry,
    emitted: Option<&mut BTreeSet<SchemaId>>,
    memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<SchemaId> {
    let PreparedFrame { record, slice_bodies, _reservations } = prepare_frame_record(batch, rows, memory)?;
    let registered = registry.register_wire_schema(record.schema_ref())?;
    let already_emitted = emitted.as_ref().map(|seen| seen.contains(&registered.id));
    let inline_schema = ipc_step::inline_schema_needed(already_emitted)
        .then_some(registered.schema_ipc_bytes.as_ref());
    write_compact_record(&record, &slice_bodies, &registered, inline_schema, memory, out)?;
    if let Some(seen) = emitted { seen.insert(registered.id); }
    Ok(registered.id)
}

fn write_compact_record(
    record: &RecordBatch,
    slice_bodies: &[Option<usize>],
    registered: &RegisteredSchema,
    inline_schema: Option<&[u8]>,
    memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<()> {
    let options = compact_ipc_write_options()?;
    if try_write_compact_spanned_frame(record, registered.id, inline_schema, memory, out)? {
        return Ok(());
    }

    let scratch = record.columns().iter().zip(slice_bodies.iter().copied()).try_fold(0usize, |bound, (array, body)| {
        let bytes = match body {
            Some(bytes) => bytes,
            None => array.to_data().get_slice_memory_size().map_err(|error| invalid(crate::errors::FRAGMENT_ENCODE, error))?,
        };
        ipc_step::scratch_bound_step(bound, bytes)
            .ok_or_else(|| invalid(crate::errors::FRAGMENT_ENCODE, "IPC allocation bound overflow"))
    })?;
    let _encoding = memory.reserve(scratch)?;
    let prefix = out.as_slice().len();
    out.write_all(&[0; 8]).map_err(fragment_io)?;
    write_compact_header(out, registered.id, inline_schema).map_err(fragment_io)?;
    let mut tracker = DictionaryTracker::new(false);
    for _ in 0..registered.dictionary_count {
        tracker.next_dict_id();
    }
    let (dictionaries, page) = IpcDataGenerator::default().encode(
        record, &mut tracker, &options, &mut CompressionContext::default(),
    ).map_err(fragment_arrow_error)?;
    for message in dictionaries.into_iter().chain([page]) {
        write_message(&mut *out, message, &options).map_err(fragment_arrow_error)?;
    }
    out.write_all(&IPC_END).map_err(fragment_io)?;
    close_fragment(out, prefix)
}

/// Makes room for a frame with these parts and the end of its stream, and writes its length.
fn open_frame(out: &mut FragmentBytes, head: usize, metadata: usize, body: usize) -> Result<()> {
    let (length, taken) = fragment::frame_size(head, metadata, body)
        .ok_or_else(|| invalid(crate::errors::FRAGMENT_ENCODE, "Fragment byte length overflow"))?;
    out.room_for(taken)?;
    out.write_all(&fragment::length_prefix(length)).map_err(fragment_io)
}

fn try_write_compact_spanned_frame(
    record: &RecordBatch,
    id: SchemaId,
    inline_schema: Option<&[u8]>,
    memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<bool> {
    let Some(spans) = RecordSpans::exact(record, COMPACT_IPC_ALIGNMENT, memory)? else { return Ok(false); };
    let (metadata, body) = spans.framed_metadata().map_err(|error| invalid(crate::errors::FRAGMENT_ENCODE, error))?;
    let header_len = frames::head_length(inline_schema.map(<[u8]>::len))
        .ok_or_else(|| invalid(crate::errors::FRAGMENT_ENCODE, "Compact fragment header length overflow"))?;
    open_frame(out, header_len, metadata.len(), body)?;
    write_compact_header(out, id, inline_schema).map_err(fragment_io)?;
    out.write_all(&metadata).map_err(fragment_io)?;
    spans.write_body(out).map_err(fragment_io)?;
    out.write_all(&IPC_END).map_err(fragment_io)?;
    Ok(true)
}

fn try_write_spanned_frame(record: &RecordBatch, options: &IpcWriteOptions, memory: &Arc<MemoryBudget>,
    out: &mut FragmentBytes,
) -> Result<bool> {
    let Some(spans) = RecordSpans::exact(record, IPC_ALIGNMENT, memory)? else { return Ok(false); };
    let (metadata, body) = spans.framed_metadata().map_err(|error| invalid(crate::errors::FRAGMENT_ENCODE, error))?;
    let mut schema = Vec::new();
    let message = rtdb_ipc::encode_schema_message(
        record.schema_ref(), &mut DictionaryTracker::new(false), options,
    )?;
    write_message(&mut schema, message, options).map_err(fragment_arrow_error)?;

    open_frame(out, schema.len(), metadata.len(), body)?;
    out.write_all(&schema).map_err(fragment_io)?;
    out.write_all(&metadata).map_err(fragment_io)?;
    spans.write_body(out).map_err(fragment_io)?;
    out.write_all(&IPC_END).map_err(fragment_io)?;
    Ok(true)
}

/// The batches `encode_batch` or `encode_batch_compact_stream` wrote into `bytes`, each charged to `memory` for what it retains.
pub fn decode_batches(bytes: Buffer, memory: &Arc<MemoryBudget>) -> Result<Vec<ColumnBatch>> {
    decode_batches_observed(bytes, memory, |_| {})
}

pub fn decode_batches_observed(bytes: Buffer, memory: &Arc<MemoryBudget>, observe: impl FnMut(&RecordBatch)) -> Result<Vec<ColumnBatch>> {
    decode_fragment_frames(bytes, &EmptySchemaResolver, memory, true, observe)
}

/// Decodes compact Schema-ID frames (resolving `SchemaId` from `resolver` or in-stream definitions)
/// as well as legacy self-describing Arrow IPC frames, preserving identical `MemoryBudget` accounting
/// and zero-copy buffer retention.
pub fn decode_batches_with_schema(
    bytes: Buffer,
    resolver: &dyn SchemaResolver,
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<ColumnBatch>> {
    decode_batches_with_schema_observed(bytes, resolver, memory, |_| {})
}

pub fn decode_batches_with_schema_observed(
    bytes: Buffer,
    resolver: &dyn SchemaResolver,
    memory: &Arc<MemoryBudget>,
    observe: impl FnMut(&RecordBatch),
) -> Result<Vec<ColumnBatch>> {
    decode_fragment_frames(bytes, resolver, memory, true, observe)
}

fn decode_fragment_frames(
    mut rest: Buffer,
    resolver: &dyn SchemaResolver,
    memory: &Arc<MemoryBudget>,
    retain: bool,
    mut observe: impl FnMut(&RecordBatch),
) -> Result<Vec<ColumnBatch>> {
    let malformed = |message: &str| invalid(crate::errors::FRAGMENT_DECODE, message);
    let mut batches = Vec::new();
    let mut stream_schemas: BTreeMap<SchemaId, Arc<RegisteredSchema>> = BTreeMap::new();
    while !rest.is_empty() {
        let length = frames::frame_length(rest.as_slice()).ok_or_else(|| malformed("A fragment frame is truncated"))?;
        let frame = rest.slice_with_length(8, length);
        rest.advance(8 + length);
        match ipc_step::fragment_dispatch(frames::is_compact(frame.as_slice()), retain) {
            ipc_step::FragmentDispatch::Compact =>
                decode_compact_fragment(frame, resolver, &mut stream_schemas, memory, retain, &mut batches, &mut observe)?,
            ipc_step::FragmentDispatch::Retained =>
                decode_retained_fragment(frame, memory, &mut batches, &mut observe)?,
            ipc_step::FragmentDispatch::Copied =>
                decode_copied_fragment(&frame, memory, &mut batches)?,
        }
    }
    Ok(batches)
}

fn resolve_compact_schema(
    inline_schema: Option<&[u8]>,
    schema_id: SchemaId,
    resolver: &dyn SchemaResolver,
    stream_schemas: &mut BTreeMap<SchemaId, Arc<RegisteredSchema>>,
    memory: &Arc<MemoryBudget>,
) -> Result<Arc<RegisteredSchema>> {
    let malformed = |message: &str| invalid(crate::errors::FRAGMENT_DECODE, message);
    let Some(schema) = inline_schema else {
        return stream_schemas.get(&schema_id).cloned()
            .or_else(|| resolver.resolve(schema_id))
            .ok_or_else(|| malformed("Unknown compact fragment schema id"));
    };
    let scratch_bound = ipc_step::compact_schema_scratch_bound(schema.len())
        .ok_or_else(|| malformed("Compact fragment schema exceeds addressable memory"))?;
    let _schema_scratch = memory.reserve(scratch_bound)?;
    let registered = Arc::new(RegisteredSchema::from_schema_message(schema)?);
    if registered.id != schema_id {
        return Err(malformed("Compact fragment schema id disagrees with its schema message"));
    }
    stream_schemas.insert(schema_id, Arc::clone(&registered));
    resolver.register(Arc::clone(&registered));
    Ok(registered)
}

fn decode_compact_fragment(
    frame: Buffer,
    resolver: &dyn SchemaResolver,
    stream_schemas: &mut BTreeMap<SchemaId, Arc<RegisteredSchema>>,
    memory: &Arc<MemoryBudget>,
    retain: bool,
    batches: &mut Vec<ColumnBatch>,
    observe: &mut impl FnMut(&RecordBatch),
) -> Result<()> {
    let malformed = |message: &str| invalid(crate::errors::FRAGMENT_DECODE, message);
    let bytes = frame.as_slice();
    let head = frames::read_compact(bytes).map_err(|why| malformed(why.reason()))?;
    let registered = resolve_compact_schema(head.schema, SchemaId(head.schema_id), resolver, stream_schemas, memory)?;
    let stream = if retain {
        OwnedStream::read_buffer_with_schema(frame.slice(head.body), Arc::clone(&registered.decoded_schema), memory)
            .map_err(fragment_decode_error)?
    } else {
        let body = bytes.get(head.body..).ok_or_else(|| malformed("Compact fragment body offset out of range"))?;
        OwnedStream::read_with_schema(body, Arc::clone(&registered.decoded_schema), memory)
            .map_err(fragment_decode_error)?
    };
    if !ipc_step::compact_stream_has_pages(stream.pages().len()) {
        return Err(malformed("A compact fragment frame carries no record batch"));
    }
    for page in stream.into_pages() {
        observe(page.as_record_batch());
        batches.push(decode_fragment_batch(page, memory)?);
    }
    Ok(())
}

fn decode_retained_fragment(frame: Buffer, memory: &Arc<MemoryBudget>, batches: &mut Vec<ColumnBatch>,
    observe: &mut impl FnMut(&RecordBatch)) -> Result<()> {
    let stream = OwnedStream::read_buffer(frame, memory).map_err(fragment_decode_error)?;
    for page in stream.into_pages() {
        observe(page.as_record_batch());
        batches.push(decode_fragment_batch(page, memory)?);
    }
    Ok(())
}

fn fragment_decode_error(error: Anomaly) -> Anomaly {
    if error.is(&Kind::Incorrect(IncorrectKind::Invalid)) { invalid(crate::errors::FRAGMENT_DECODE, error) } else { error }
}

fn decode_copied_fragment(frame: &[u8], memory: &Arc<MemoryBudget>, batches: &mut Vec<ColumnBatch>) -> Result<()> {
    let stream = OwnedStream::read(frame, memory).map_err(fragment_decode_error)?;
    for page in stream.into_pages() {
        batches.push(decode_fragment_batch(page, memory)?);
    }
    Ok(())
}

fn decode_fragment_column(
    field: &ArrowField,
    array: &ArrayRef,
    backing: &[Arc<MemoryReservation>],
    reservation: &mut Arc<MemoryReservation>,
    memory: &Arc<MemoryBudget>,
) -> Result<Column> {
    let malformed = |message: &str| invalid(crate::errors::FRAGMENT_DECODE, message);
    let overflow = || malformed("Fragment column metadata exceeds addressable memory");
    if field.metadata().get(COLUMN_KEY).map(String::as_str) != Some("arrow") {
        return Err(malformed("A fragment column has no Arrow encoding"));
    }
    if !field.metadata().contains_key(NAME_KEY) { return Err(malformed("A fragment column has no name")); }
    let logical_bytes = field.metadata().get(LOGICAL_KEY).map_or(0, String::len);
    let bound = ipc_step::column_decode_bound(field.size(), logical_bytes).ok_or_else(overflow)?;
    let nested = nested_layout(array.data_type());
    let mut owner = if nested {
        memory.reserve_with_backing(bound, backing.iter().cloned())?
    } else {
        memory.reserve(bound)?
    };
    let mut metadata = field.metadata().clone();
    metadata.remove(COLUMN_KEY);
    let name = metadata.remove(NAME_KEY).ok_or_else(|| malformed("A fragment column has no name"))?;
    let logical = metadata.remove(LOGICAL_KEY).map(|logical| serde_json::from_str::<LogicalType>(&logical))
        .transpose().map_err(|error| invalid(crate::errors::FRAGMENT_DECODE, error))?;
    let field = Arc::new(field.clone().with_name(name).with_metadata(metadata));
    let logical_retained = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let bytes = ipc_step::column_settled_bytes(logical_retained, field.size(), nested, size_of::<Arc<MemoryReservation>>())
        .ok_or_else(overflow)?;
    let lease = sole_grant(&mut owner)?;
    lease.settle_to(bytes)?;
    if !nested {
        sole_grant(reservation)?.absorb(lease)?;
    }
    Ok(fragment_column(Arc::clone(array), field, logical, &owner))
}

fn decode_fragment_batch(page: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    let overflow = || invalid(crate::errors::FRAGMENT_DECODE, "Fragment column metadata exceeds addressable memory");
    let record = page.as_record_batch();
    let backing = page_backing(&page);
    let base = ipc_step::batch_base_reservation(record.num_columns(), size_of::<Column>()).ok_or_else(overflow)?;
    let mut reservation = memory.reserve_with_backing(base, backing.iter().cloned())?;
    let mut columns = Vec::with_capacity(record.num_columns());
    for (field, array) in record.schema_ref().fields().iter().zip(record.columns()) {
        columns.push(decode_fragment_column(field.as_ref(), array, &backing, &mut reservation, memory)?);
    }
    Ok(ColumnBatch::sharing(columns, record.num_rows(), reservation))
}

/// The distinct reservations funding a decoded page's adopted wire buffers.
fn page_backing(page: &FundedBatch) -> Vec<Arc<MemoryReservation>> {
    let mut leases: Vec<Arc<MemoryReservation>> = Vec::new();
    for owner in page.columns().iter().flat_map(|column| column.owners()) {
        if let Some(lease) = owner.adopted_reservation()
            && !leases.iter().any(|existing| Arc::ptr_eq(existing, lease))
        {
            leases.push(Arc::clone(lease));
        }
    }
    leases
}

#[cfg(test)]
mod tests {
    use rtdb_arrow_ipc::writer::StreamWriter;
    use rtdb_storage_encoding::value::Value;
    use super::*;

    impl SchemaRegistry {
        fn register_arrow_batch_schema(&self, batch: &ColumnBatch) -> Result<Arc<RegisteredSchema>> {
            let mut fields = Vec::with_capacity(batch.columns.len());
            for (position, column) in batch.columns.iter().enumerate() {
                let Column::Arrow { field, logical, .. } = column else {
                    return Err(invalid(crate::errors::FRAGMENT_ENCODE, "Batch schema registration requires packed Arrow columns"));
                };
                fields.push(wire_field(position, field, logical.as_ref())?);
            }
            let schema = Arc::new(ArrowSchema::new(fields));
            self.register_wire_schema(&schema)
        }
    }

    #[test]
    fn encoded_buffer_keeps_the_charge_until_the_last_slice_drops() {
        let memory = MemoryBudget::new(1 << 20);
        let (buffer, len) = encode_buffer(&memory, |out| {
            out.write_all(b"record").unwrap();
            Ok(out.as_slice().len())
        }).unwrap();
        let tail = buffer.slice(1);
        drop(buffer);
        assert_eq!(tail.as_slice(), b"ecord");
        assert_eq!(len, 6);
        assert!(memory.used_bytes() > 0);
        drop(tail);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_fragment_packs_mixed_float_widths_and_nulls_in_one_fixed_list_frame() {
        use arrow_array::{Array, FixedSizeListArray, Float32Array, Float64Array, UnionArray};
        let memory = MemoryBudget::new(4 << 20);
        let nan = f64::from_bits(0x7ff8_0000_0000_4321);
        let mut unpacked = rtdb_storage_encoding::list_value::ListValue::from(vec![Value::Bool(false), Value::Bool(true)]);
        unpacked.values_mut().unwrap().splice(.., [Value::F32(11.0), Value::F64(-0.0)]);
        let values = vec![
            Value::FixedSizeList(rtdb_storage_encoding::list_value::ListValue::from_f32(Float32Array::from(vec![Some(-0.0), None]))),
            Value::Null,
            Value::FixedSizeList(rtdb_storage_encoding::list_value::ListValue::from_f64(Float64Array::from(vec![Some(nan), Some(7.5)]))),
            Value::FixedSizeList(unpacked),
        ];
        let (column, charge) = rtdb_columnar::pack_evaluated_column(&values, &memory).unwrap();
        let batch = ColumnBatch::settled(vec![column], 4, charge).unwrap();
        let mut bytes = FragmentBytes::new(&memory);
        encode_batch(&batch, &memory, &mut bytes).unwrap();
        let batches = decode_batches(bytes.into_ipc_buffer(), &memory).unwrap();
        let [frame] = batches.as_slice() else { panic!("one fixed-width IPC frame") };
        let Column::Selected(selection) = &frame.columns[0] else { panic!("decoded Arrow-backed selection") };
        let mut sources = selection.source_layouts();
        let (array, _, _) = sources.next().unwrap();
        assert!(sources.next().is_none());
        let array = array.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert!(array.is_null(1));
        assert!(array.values().as_any().is::<UnionArray>());
        for (row, expected) in values.iter().enumerate() {
            assert_eq!(serde_json::to_vec(&frame.columns[0].value(row).unwrap()).unwrap(), serde_json::to_vec(expected).unwrap());
        }
    }

    #[test]
    fn encoded_buffer_releases_the_partial_write_on_admission_failure() {
        let memory = MemoryBudget::new(32 + 64);
        let error = encode_buffer(&memory, |out| {
            out.write_all(&[1; 32]).unwrap();
            out.write_all(&[2; 16]).unwrap();
            out.write_all(&[3; 17]).map_err(fragment_io)
        }).unwrap_err();
        assert!(error.is(&Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
        assert_eq!(memory.used_bytes(), 0);
    }

    fn received(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Buffer {
        let mut reply = FragmentBytes::new(memory);
        reply.write_all(bytes).unwrap();
        reply.into_ipc_buffer()
    }

    #[test]
    fn fragment_bytes_admit_the_accumulated_response() {
        let memory = MemoryBudget::new(32 + 64);
        let mut out = FragmentBytes::new(&memory);
        out.write_all(&[1; 32]).unwrap();
        out.write_all(&[2; 16]).unwrap();

        assert!(out.write_all(&[3; 17]).is_err());
        assert_eq!(out.as_slice().len(), 48);
        assert_eq!((memory.used_bytes(), memory.peak_bytes()), (64, 32 + 64));
        assert_eq!(&out.as_slice()[32..], &[2; 16]);
        drop(out);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_sliced_fragment_fits_without_staging_and_matches_the_arrow_writer() {
        use arrow_array::StringArray;
        use rtdb_storage_encoding::logical::ScalarType;

        let source_memory = MemoryBudget::new(1 << 20);
        let memory = MemoryBudget::new(256 << 10);
        let value = "x".repeat(128 << 10);
        let array: ArrayRef = Arc::new(StringArray::from(vec![Some("before"), Some(value.as_str()), None, Some("after")]));
        let field = Arc::new(ArrowField::new("value", DataType::Utf8, true)
            .with_metadata([("unit", "text")]));
        let logical = LogicalType::Scalar(ScalarType::Utf8);
        let batch = ColumnBatch::settled(vec![Column::Arrow {
            array: Arc::clone(&array), field: Arc::clone(&field), logical: Some(logical.clone()),
        }], 4, source_memory.reserve(256).unwrap()).unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![wire_field(0, &field, Some(&logical)).unwrap()]));
        let record = RecordBatch::try_new(Arc::clone(&schema), vec![array.slice(1, 2)]).unwrap();
        let options = IpcWriteOptions::try_new(IPC_ALIGNMENT, false, MetadataVersion::V5).unwrap();
        let mut writer = StreamWriter::try_new_with_options(Vec::new(), &schema, options).unwrap();
        writer.write(&record).unwrap();
        let expected = writer.into_inner().unwrap();

        let mut actual = FragmentBytes::new(&memory);
        append_frame(&batch, 1..3, &memory, &mut actual).unwrap();
        assert_eq!(&actual.as_slice()[..8], &(expected.len() as u64).to_be_bytes());
        assert_eq!(&actual.as_slice()[8..], expected.as_slice());
        assert_eq!(memory.used_bytes(), actual.capacity());
        drop(actual);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn fragment_frames_round_trip_wide_decimal_metadata_with_or_without_record_spans() {
        use arrow_array::{builder::StringDictionaryBuilder, cast::AsArray, types::Int8Type};
        use rtdb_storage_encoding::decimal_text::DecimalValue;

        let memory = MemoryBudget::new(1 << 20);
        let value = Value::Decimal(DecimalValue::new((-451i128).to_be_bytes().to_vec(), 300, -130, 128).unwrap());
        let logical = value.logical_type().maybe();
        let values = [value, Value::Null];
        let field = Arc::new(rtdb_columnar::to_field("amount", &logical).unwrap());
        let array = rtdb_columnar::copy_array(&logical, &values).unwrap();

        for with_dictionary in [false, true] {
            let mut columns = vec![Column::Arrow { array: Arc::clone(&array), field: Arc::clone(&field), logical: Some(logical.clone()) }];
            if with_dictionary {
                let mut builder = StringDictionaryBuilder::<Int8Type>::new();
                builder.append("first").unwrap();
                builder.append("second").unwrap();
                let array: ArrayRef = Arc::new(builder.finish());
                let field = Arc::new(ArrowField::new("labels", array.data_type().clone(), false));
                columns.push(Column::Arrow { array, field, logical: None });
            }
            let batch = ColumnBatch::settled(columns, 2, memory.reserve(4096).unwrap()).unwrap();
            let mut bytes = FragmentBytes::new(&memory);
            encode_batch(&batch, &memory, &mut bytes).unwrap();

            let decoded = decode_batches_observed(bytes.into_ipc_buffer(), &memory, |record| {
                assert_eq!(rtdb_storage_encoding::decimal_arrow::decimal_field_parameters(record.schema_ref().field(0)).unwrap(),
                    Some(rtdb_storage_encoding::decimal_arrow::DecimalParameters { precision: 300, scale: -130, bit_width: 128 }));
                if with_dictionary {
                    let dictionary = record.column(1).as_dictionary::<Int8Type>();
                    let labels = dictionary.values().as_string::<i32>();
                    assert_eq!(labels.iter().collect::<Vec<_>>(), [Some("first"), Some("second")]);
                }
            }).unwrap();
            let [decoded] = decoded.as_slice() else { panic!("Expected one frame") };
            assert_eq!(decoded.len, values.len());
            for (row, value) in values.iter().enumerate() {
                assert_eq!(&decoded.columns[0].value(row).unwrap(), value);
            }
        }
    }

    #[test]
    fn decoded_fragment_values_keep_the_charged_reply_allocation() {
        use arrow_array::StringArray;

        let reply_memory = MemoryBudget::new(1 << 20);
        let memory = MemoryBudget::new(1 << 20);
        let column = Column::Arrow {
            array: Arc::new(StringArray::from(vec!["retained"])),
            field: Arc::new(ArrowField::new("text", arrow_schema::DataType::Utf8, false)),
            logical: None,
        };
        let batch = ColumnBatch::settled(vec![column], 1, memory.reserve(256).unwrap()).unwrap();
        let mut reply = FragmentBytes::new(&reply_memory);
        encode_batch(&batch, &memory, &mut reply).unwrap();
        drop(batch);
        let reply_addresses = reply.as_slice().as_ptr_range();
        let reply_charge = reply_memory.used_bytes();

        let decoded = decode_batches(reply.into_ipc_buffer(), &memory).unwrap();
        let Column::Arrow { array, .. } = &decoded[0].columns[0] else { panic!("Expected an Arrow column") };
        let array = Arc::clone(array);
        drop(decoded);

        let text = array.as_any().downcast_ref::<StringArray>().unwrap().value(0);
        assert_eq!(text, "retained");
        assert!(reply_addresses.contains(&text.as_ptr()));
        assert_eq!(reply_memory.used_bytes(), reply_charge);
        drop(array);
        assert_eq!(reply_memory.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_nested_fragment_span_keeps_its_decoded_backing_after_the_page_drops() {
        use arrow_array::{ListArray, StringArray};
        use arrow_buffer::{NullBuffer, OffsetBuffer};

        let reply_memory = MemoryBudget::new(8 << 20);
        let memory = MemoryBudget::new(8 << 20);
        let rows = 16_384;
        let text = "x".repeat(128 << 10);
        let item = Arc::new(ArrowField::new("item", DataType::Utf8, false));
        let offsets = std::iter::once(0).chain(std::iter::repeat_n(1, rows)).collect::<Vec<_>>();
        let validity = (0..rows).map(|row| row != 1).collect::<Vec<_>>();
        let array: ArrayRef = Arc::new(ListArray::new(item, OffsetBuffer::new(offsets.into()),
            Arc::new(StringArray::from(vec![text.as_str()])), Some(NullBuffer::from(validity))));
        let field = Arc::new(ArrowField::new("items", array.data_type().clone(), true));
        let input = ColumnBatch::settled(vec![Column::Arrow { array, field, logical: None }], rows, memory.reserve(256).unwrap()).unwrap();
        let mut reply = FragmentBytes::new(&reply_memory);
        encode_batch(&input, &memory, &mut reply).unwrap();
        drop(input);
        let addresses = reply.as_slice().as_ptr_range();
        let bytes = reply.into_ipc_buffer();
        let stream = OwnedStream::read_buffer(bytes.slice(8), &memory).unwrap();
        let admitted = memory.used_bytes();
        let batch = decode_fragment_batch(stream.pages()[0].clone(), &memory).unwrap();
        assert!(memory.used_bytes() - admitted < 8 << 10);
        let Column::Selected(selected) = &batch.columns[0] else { panic!("Expected a nested selection") };
        assert_eq!(selected.fragment_source(0..rows).unwrap().1, 0..rows);
        let selection = Column::Selected(selected.clone());
        drop((bytes, stream, batch));

        let Some(Some((array, _, _, row))) = selection.arrow_cell(0) else { panic!("Expected a list") };
        let list = array.as_any().downcast_ref::<ListArray>().unwrap();
        let child = list.values().as_any().downcast_ref::<StringArray>().unwrap();
        let value = child.value(list.value_offsets()[row] as usize);
        assert_eq!(value, text);
        assert!(addresses.contains(&value.as_ptr()));
        assert_eq!(selection.value(1).unwrap(), Value::Null);
        assert_eq!(selection.value(2).unwrap(), Value::list(Vec::new()));
        assert!(reply_memory.used_bytes() > 0);
        drop(selection);
        assert_eq!(reply_memory.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_copying_frame_keeps_the_admitted_reply_prefix() {
        use arrow_array::StringArray;
        use arrow_schema::DataType;

        let source = MemoryBudget::new(16 << 20);
        let memory = MemoryBudget::new(512 << 10);
        let large = "x".repeat(128 << 10);
        let mut reply = FragmentBytes::new(&source);
        let append = |reply: &mut FragmentBytes, text: &str| {
            let column = Column::Arrow {
                array: Arc::new(StringArray::from(vec![text])),
                field: Arc::new(ArrowField::new("text", DataType::Utf8, false)),
                logical: None,
            };
            let batch = ColumnBatch::settled(vec![column], 1, source.reserve(256).unwrap()).unwrap();
            encode_frame(&batch, 0..1, &source, reply).unwrap();
        };
        append(&mut reply, "prefix");
        let second = reply.as_slice().len();
        append(&mut reply, &large);
        let addresses = reply.as_slice().as_ptr_range();
        let bytes = reply.into_ipc_buffer();
        let second = bytes.slice(second + 8);
        let error = rtdb_ipc::OwnedStream::read_buffer(second, &memory).err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");

        let detached_memory = MemoryBudget::new(1 << 20);
        let detached = decode_fragment_frames(bytes.clone(), &EmptySchemaResolver, &detached_memory, false, |_| {}).unwrap();
        let refused = MemoryBudget::new(large.len() - 1);
        let error = decode_fragment_frames(bytes.clone(), &EmptySchemaResolver, &refused, false, |_| {}).err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(refused.used_bytes(), 0);

        // Decoding retains every frame and fails, rather than copying instead, when the budget cannot hold one.
        let error = decode_batches(bytes.clone(), &memory).err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(memory.used_bytes(), 0);

        let roomy = MemoryBudget::new(16 << 20);
        let decoded = decode_batches(bytes, &roomy).unwrap();
        let [first, second] = decoded.as_slice() else { panic!("Expected two batches") };
        for (batch, expected) in [(first, "prefix"), (second, large.as_str())] {
            let Column::Arrow { array, .. } = &batch.columns[0] else { panic!("Expected an Arrow column") };
            let text = array.as_any().downcast_ref::<StringArray>().unwrap().value(0);
            assert_eq!(text, expected);
            assert!(addresses.contains(&text.as_ptr()));
        }
        drop(decoded);
        assert_eq!(source.used_bytes(), 0);
        let Column::Arrow { array, .. } = &detached[1].columns[0] else { panic!("Expected detached Arrow") };
        let array = Arc::clone(array);
        drop(detached);
        assert_eq!(array.as_any().downcast_ref::<StringArray>().unwrap().value(0), large);
        assert!(detached_memory.used_bytes() >= large.len());
        drop(array);
        assert_eq!(detached_memory.used_bytes(), 0);
    }

    #[test]
    fn fragment_decoder_refuses_truncated_frames_and_invalid_wire_layouts() {
        use arrow_array::Int64Array;
        use rtdb_arrow_ipc::writer::StreamWriter;

        let memory = MemoryBudget::new(1 << 20);
        let stream = |metadata: arrow_schema::Metadata| {
            let field = ArrowField::new("c0", arrow_schema::DataType::Int64, false).with_metadata(metadata);
            let schema = Arc::new(ArrowSchema::new(vec![field]));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![42]))]).unwrap();
            let mut writer = StreamWriter::try_new(Vec::new(), &schema).unwrap();
            writer.write(&batch).unwrap();
            writer.into_inner().unwrap()
        };
        let decode = |frame: &[u8], length: usize| {
            let mut bytes = (length as u64).to_be_bytes().to_vec();
            bytes.extend_from_slice(frame);
            decode_batches(received(&bytes, &memory), &memory)
        };
        let current = stream([(COLUMN_KEY, "arrow"), (NAME_KEY, "n")].into());
        let decoded = decode(&current, current.len()).unwrap();
        assert_eq!(decoded[0].columns[0].value(0).unwrap(), Value::I64(42));
        drop(decoded);
        let missing_encoding = stream(Default::default());
        let missing_name = stream([(COLUMN_KEY, "arrow")].into());
        let old = stream([(COLUMN_KEY, "values")].into());
        let mut trailing = current.clone();
        trailing.push(0);
        for (frame, length) in [
            (current.as_slice(), current.len() + 1),
            (&current[..current.len() - 8], current.len() - 8),
            (trailing.as_slice(), trailing.len()),
            (old.as_slice(), old.len()),
            (missing_encoding.as_slice(), missing_encoding.len()),
            (missing_name.as_slice(), missing_name.len()),
        ] {
            assert_eq!(decode(frame, length).err().unwrap().code.name, "rtdb.query/fragment-decode");
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn fragment_preserves_completed_frames_after_a_partial_write_fails_admission() {
        let source_memory = MemoryBudget::new(32 << 20);
        let memory = MemoryBudget::new(1 << 20);
        let data = vec![9u8; 1 << 20];
        let array = arrow_array::BinaryArray::from_iter_values([data.as_slice(), data.as_slice()]);
        let column = Column::Arrow {
            array: Arc::new(array),
            field: Arc::new(ArrowField::new("data", arrow_schema::DataType::Binary, false)),
            logical: None,
        };
        let flags = Column::Arrow {
            array: Arc::new(arrow_array::BooleanArray::from(vec![true; 8]).slice(0, 2)),
            field: Arc::new(ArrowField::new("flag", DataType::Boolean, false)),
            logical: None,
        };
        let batch = ColumnBatch::settled(vec![column, flags], 2, source_memory.reserve(256).unwrap()).unwrap();
        let mut out = FragmentBytes::new(&memory);
        let (first_col, first_charge) = rtdb_columnar::pack_evaluated_column(&[Value::I64(42)], &source_memory).unwrap();
        let first = ColumnBatch::settled(vec![first_col], 1, first_charge).unwrap();
        encode_batch(&first, &memory, &mut out).unwrap();
        let prefix = out.as_slice().to_vec();

        let error = encode_batch(&batch, &memory, &mut out).unwrap_err();
        assert!(error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
        assert_eq!(out.as_slice(), prefix);

        let frames = decode_batches(out.into_ipc_buffer(), &source_memory).unwrap();
        let [first] = frames.as_slice() else { panic!("Expected only the completed frame") };
        assert_eq!(first.len, 1);
        assert_eq!(first.columns[0].value(0).unwrap(), Value::I64(42));
    }

    /// Rows selected from several run-end sources are copied into one run-end array, so a frame holds no more rows than
    /// its run ends can count, decided before encoding rather than by halving a frame that failed.
    #[test]
    fn a_selection_over_narrow_run_end_sources_splits_frames_at_the_run_end_width() {
        use arrow_array::{Array, Int16Array, Int64Array, RunArray, types::Int16Type};
        use rtdb_columnar::SelectedColumn;

        let memory = MemoryBudget::new(256 << 20);
        let half = 20_000usize;
        let source = |value: i64| -> ArrayRef {
            Arc::new(RunArray::<Int16Type>::try_new(&Int16Array::from(vec![half as i16]), &Int64Array::from(vec![value])).unwrap())
        };
        let (left, right) = (source(1), source(2));
        let field = Arc::new(ArrowField::new("v", left.data_type().clone(), false));
        let rows = 2 * half;
        let selected = SelectedColumn::new(
            vec![Some((left, Arc::clone(&field), None, None)), Some((right, Arc::clone(&field), None, None))],
            Arc::new((0..rows).map(|row| (row % 2, row / 2)).collect()),
        );
        let batch = ColumnBatch::settled(vec![Column::Selected(selected)], rows, memory.reserve(256).unwrap()).unwrap();
        let mut out = FragmentBytes::new(&memory);
        encode_batch(&batch, &memory, &mut out).unwrap();
        let frames = decode_batches(out.into_ipc_buffer(), &memory).unwrap();
        let width = i16::MAX as usize;
        assert_eq!(frames.iter().map(|frame| frame.len).collect::<Vec<_>>(), [width, rows - width]);
        for (frame, start) in frames.iter().zip([0, width]) {
            for row in [0, 1, frame.len - 1] {
                assert_eq!(frame.columns[0].value(row).unwrap(), Value::I64(((start + row) % 2 + 1) as i64));
            }
        }
    }

    #[test]
    fn sibling_layout_splits_encode_contiguous_nested_columns_under_visible_admission() {
        use arrow_array::{Array, Int64Array, ListArray, StringArray};
        use arrow_buffer::{NullBuffer, OffsetBuffer};
        use arrow_schema::DataType;
        use rtdb_storage_encoding::logical::{ListKind, ScalarType};
        use rtdb_columnar::SelectedColumn;

        let source_memory = MemoryBudget::new(16 << 20);
        let memory = MemoryBudget::new(256 << 10);
        let logical = LogicalType::List { kind: ListKind::List, element: Box::new(LogicalType::Scalar(ScalarType::Utf8)) }.maybe();
        let field = rtdb_columnar::to_field("items", &logical).unwrap()
            .with_metadata([("unit", "item")]);
        let DataType::List(item) = field.data_type() else { unreachable!() };
        let unpublished = "x".repeat(1 << 20);
        let child = StringArray::from_iter_values(std::iter::once(unpublished.as_str())
            .chain(std::iter::repeat_n("item", 1024)).chain(std::iter::once(unpublished.as_str())));
        let source: ArrayRef = Arc::new(ListArray::new(Arc::clone(item), OffsetBuffer::new(vec![0, 1, 513, 513, 513, 1025, 1026].into()),
            Arc::new(child), Some(NullBuffer::from(vec![true, true, false, true, true, true]))));
        let field = Arc::new(field);
        let grant = source_memory.reserve(source.get_array_memory_size()).unwrap();
        let selected = SelectedColumn::new(vec![Some((Arc::clone(&source), Arc::clone(&field), Some(logical.clone()), Some(grant)))],
            Arc::new((1..5).map(|row| (0, row)).collect()));
        let layout = |array: ArrayRef| Some((Arc::clone(&array), Arc::new(ArrowField::new("split", array.data_type().clone(), false)), None, None));
        let split = SelectedColumn::new(vec![layout(Arc::new(Int64Array::from(vec![10, 20]))), layout(Arc::new(StringArray::from(vec!["third", "fourth"])))],
            Arc::new(vec![(0, 0), (0, 1), (1, 0), (1, 1)]));
        let direct = source.slice(1, 4);
        let batch = ColumnBatch::settled(vec![
            Column::Arrow { array: Arc::clone(&direct), field: Arc::clone(&field), logical: Some(logical.clone()) },
            Column::Selected(selected.clone()), Column::Selected(split.clone()),
        ], 4, source_memory.reserve(256).unwrap()).unwrap();
        let mut actual = FragmentBytes::new(&memory);
        encode_batch(&batch, &memory, &mut actual).unwrap();
        assert!(actual.as_slice().len() < 32 << 10);

        let mut reference = FragmentBytes::new(&source_memory);
        for rows in [0..2, 2..4] {
            let (array, direct_grant) = compact_arrow_rows(direct.as_ref(), &field, rows.clone(), &source_memory).unwrap();
            let ((selected_array, selected_field, selected_logical), _selected_grant) = selected.fragment_vector(rows.clone(), &source_memory).unwrap();
            let ((split_array, split_field, split_logical), _split_grant) = split.fragment_vector(rows.clone(), &source_memory).unwrap();
            let packed = ColumnBatch::settled(vec![
                Column::Arrow { array, field: Arc::clone(&field), logical: Some(logical.clone()) },
                Column::Arrow { array: selected_array, field: selected_field, logical: selected_logical },
                Column::Arrow { array: split_array, field: split_field, logical: split_logical },
            ], rows.len(), direct_grant).unwrap();
            encode_batch(&packed, &source_memory, &mut reference).unwrap();
        }
        let actual = decode_batches(actual.into_ipc_buffer(), &source_memory).unwrap();
        let reference = decode_batches(reference.into_ipc_buffer(), &source_memory).unwrap();
        assert_eq!(actual.iter().map(|frame| frame.len).collect::<Vec<_>>(), [2, 2]);
        assert_eq!(reference.len(), actual.len());
        for (actual, expected) in actual.iter().zip(&reference) {
            for (column, expected) in actual.columns.iter().zip(&expected.columns) {
                for row in 0..actual.len { assert_eq!(column.value(row).unwrap(), expected.value(row).unwrap()); }
            }
            for column in &actual.columns[..2] {
                let Column::Selected(column) = column else { panic!("expected a decoded nested field") };
                let (_, wire_field, wire_logical) = column.source_layouts().next().unwrap();
                assert_eq!(wire_field, field.as_ref());
                assert_eq!(wire_logical, Some(&logical));
            }
        }
    }

    #[test]
    fn incompatible_nested_slice_gathers_without_serializing_a_null_lists_hidden_children() {
        use arrow_array::{ListArray, StringArray};
        use arrow_buffer::{NullBuffer, OffsetBuffer};
        use arrow_schema::DataType;

        let memory = MemoryBudget::new(1 << 20);
        let item = Arc::new(ArrowField::new("item", DataType::Utf8, true));
        let array: ArrayRef = Arc::new(ListArray::new(item, OffsetBuffer::new(vec![0, 1, 2, 3].into()),
            Arc::new(StringArray::from(vec!["first", "hidden-payload-under-null", "last"])),
            Some(NullBuffer::from(vec![true, false, true]))));
        let field = Arc::new(ArrowField::new("nested", array.data_type().clone(), true));
        let batch = ColumnBatch::settled(vec![Column::Arrow { array, field, logical: None }], 3, memory.reserve(1024).unwrap()).unwrap();
        let mut out = FragmentBytes::new(&memory);
        append_frame(&batch, 1..3, &memory, &mut out).unwrap();
        assert!(!out.as_slice().windows(b"hidden-payload-under-null".len()).any(|bytes| bytes == b"hidden-payload-under-null"));

        let frames = decode_batches(out.into_ipc_buffer(), &memory).unwrap();
        let [frame] = frames.as_slice() else { panic!("expected one frame") };
        assert_eq!(frame.len, 2);
        for row in 0..2 {
            assert_eq!(frame.columns[0].value(row).unwrap(), batch.columns[0].value(row + 1).unwrap());
        }
    }

    #[test]
    fn nested_slice_admission_preserves_the_existing_reply_prefix_on_refusal() {
        use arrow_array::{ListArray, StringArray};
        use arrow_buffer::OffsetBuffer;
        use arrow_schema::DataType;

        let memory = MemoryBudget::new(1 << 20);
        let reply_memory = MemoryBudget::new(256);
        let item = Arc::new(ArrowField::new("item", DataType::Utf8, false));
        let array: ArrayRef = Arc::new(ListArray::new(item, OffsetBuffer::new(vec![0, 1, 2].into()),
            Arc::new(StringArray::from(vec!["first", "last"])), None));
        let field = Arc::new(ArrowField::new("items", array.data_type().clone(), false));
        let batch = ColumnBatch::settled(vec![Column::Arrow { array, field, logical: None }], 2, memory.reserve(1024).unwrap()).unwrap();
        let source_charge = memory.used_bytes();
        let mut out = FragmentBytes::new(&reply_memory);
        out.write_all(&[0x42; 16]).unwrap();

        let error = append_frame(&batch, 1..2, &memory, &mut out).unwrap_err();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(out.as_slice(), &[0x42; 16]);
        assert_eq!(memory.used_bytes(), source_charge);
    }

    #[test]
    fn a_batch_of_arrow_and_value_columns_decodes_to_the_same_cells() {
        let memory = MemoryBudget::new(64 << 20);
        let ints: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![Some(1), None, Some(3)]));
        let nested = vec![
            Value::Struct(rtdb_storage_encoding::ordered::StructFields::from([("a".to_owned(), Value::I64(1)), ("b".to_owned(), Value::Utf8("x".into()))])),
            Value::list(vec![Value::F64(f64::NAN), Value::Null]),
            Value::instant(7, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC"),
        ];
        let (nested_col, nested_charge) = rtdb_columnar::pack_evaluated_column(&nested, &memory).unwrap();
        let (nulls_col, nulls_charge) = rtdb_columnar::pack_evaluated_column(&[Value::Null, Value::Null, Value::Null], &memory).unwrap();
        let mut batch = ColumnBatch::settled(
            vec![Column::Arrow { array: ints, field: Arc::new(ArrowField::new("total", arrow_schema::DataType::Int64, true)), logical: None }],
            3,
            memory.reserve(256).unwrap(),
        ).unwrap();
        batch.append_column(nested_col, nested_charge, &memory).unwrap();
        batch.append_column(nulls_col, nulls_charge, &memory).unwrap();
        let mut bytes = FragmentBytes::new(&memory);
        encode_batch(&batch, &memory, &mut bytes).unwrap();
        encode_batch(&ColumnBatch::settled(Vec::new(), 2, memory.reserve(256).unwrap()).unwrap(), &memory, &mut bytes).unwrap();
        let decoded = decode_batches(bytes.into_ipc_buffer(), &memory).unwrap();
        let (empty_width, payload) = decoded.split_last().unwrap();
        assert_eq!((empty_width.len, empty_width.columns.len()), (2, 0), "a batch of no columns keeps its row count");
        let cells = |batch: &ColumnBatch| -> Vec<Vec<String>> { (0..batch.len).map(|row| batch.columns.iter().map(|column| format!("{:?}", column.value(row).unwrap())).collect()).collect() };
        assert_eq!(payload.iter().flat_map(cells).collect::<Vec<_>>(), cells(&batch));
        let Column::Arrow { field, .. } = &decoded[0].columns[0] else { panic!("an Arrow column stays one") };
        assert_eq!(field.name(), "total");
    }

    fn oltp_one_row_batch(memory: &Arc<MemoryBudget>, id: i64, name: &str) -> ColumnBatch {
        use rtdb_storage_encoding::{decimal_text::DecimalValue, logical::{ScalarType, TimeUnit}};

        let columns_spec: Vec<(&str, Value)> = vec![
            ("_id", Value::I64(id)),
            ("tenant", Value::Utf8("acme-prod".into())),
            ("name", Value::Utf8(name.into())),
            ("email", Value::Utf8("alice@acme.example".into())),
            ("amount_cents", Value::I64(42_500)),
            ("active", Value::Bool(true)),
            ("created_at", Value::instant(1_700_000_000_000_000, TimeUnit::Microsecond, "UTC")),
            ("balance", Value::Decimal(DecimalValue::new(123_456i128.to_be_bytes().to_vec(), 38, 2, 128).unwrap())),
        ];
        let mut columns = Vec::with_capacity(columns_spec.len());
        for (name, val) in columns_spec {
            let logical = val.logical_type().maybe();
            let field = Arc::new(rtdb_columnar::to_field(name, &logical).unwrap());
            let array = rtdb_columnar::copy_array(&logical, &[val]).unwrap();
            columns.push(Column::Arrow { array, field, logical: Some(logical) });
        }
        let _ = ScalarType::I64;
        ColumnBatch::settled(columns, 1, memory.reserve(1024).unwrap()).unwrap()
    }

    #[test]
    fn registered_schema_rejects_logical_drift_and_selected_columns() {
        let memory = MemoryBudget::new(8 << 20);
        let mut batch = oltp_one_row_batch(&memory, 1001, "Alice");
        let registry = SchemaRegistry::new();
        let registered = registry.register_arrow_batch_schema(&batch).unwrap();
        assert!(registered.matches_arrow_batch(&batch));

        let Column::Arrow { logical, .. } = batch.columns.last_mut().unwrap() else { unreachable!() };
        let original = logical.take();
        assert!(!registered.matches_arrow_batch(&batch));

        let Column::Arrow { array, field, .. } = batch.columns.pop().unwrap() else { unreachable!() };
        batch.columns.push(Column::Selected(rtdb_columnar::SelectedColumn::new(
            vec![Some((array, field, original, None))], Arc::new(vec![(0, 0)]),
        )));
        assert!(!registered.matches_arrow_batch(&batch));
        let fresh = SchemaRegistry::new();
        assert!(fresh.register_arrow_batch_schema(&batch).is_err());
        assert!(fresh.is_empty());
    }

    #[test]
    fn compact_one_row_oltp_batch_slashes_frame_bytes_compared_to_full_ipc() {
        let memory = MemoryBudget::new(8 << 20);
        let batch = oltp_one_row_batch(&memory, 1001, "Alice");
        let registry = SchemaRegistry::new();
        let registered = registry.register_arrow_batch_schema(&batch).unwrap();

        let mut legacy = FragmentBytes::new(&memory);
        encode_batch(&batch, &memory, &mut legacy).unwrap();
        let legacy_len = legacy.as_slice().len();

        let mut compact = FragmentBytes::new(&memory);
        let ids = encode_batch_compact(&batch, &registry, &memory, &mut compact).unwrap();
        assert_eq!(ids, vec![registered.id()]);
        let compact_len = compact.as_slice().len();

        let mut fast = FragmentBytes::new(&memory);
        encode_batch_with_registered_schema(&batch, &registered, &memory, &mut fast).unwrap();
        assert_eq!(fast.as_slice(), compact.as_slice());

        let saved = legacy_len.saturating_sub(compact_len);
        assert!(saved > 1_000, "expected >1000 bytes saved on 1-row OLTP batch: legacy={legacy_len}, compact={compact_len}");
        assert!(compact_len * 4 < legacy_len, "expected >4x reduction: legacy={legacy_len}, compact={compact_len}");

        let legacy_decoded = decode_batches(legacy.into_ipc_buffer(), &memory).unwrap();
        let compact_decoded = decode_batches_with_schema(compact.into_ipc_buffer(), &registry, &memory).unwrap();
        let fast_decoded = decode_batches_with_schema(fast.into_ipc_buffer(), &registry, &memory).unwrap();
        assert_eq!(legacy_decoded.len(), 1);
        assert_eq!(compact_decoded.len(), 1);
        assert_eq!(fast_decoded.len(), 1);
        for col in 0..batch.columns.len() {
            assert_eq!(compact_decoded[0].columns[col].value(0).unwrap(), legacy_decoded[0].columns[col].value(0).unwrap());
            assert_eq!(fast_decoded[0].columns[col].value(0).unwrap(), legacy_decoded[0].columns[col].value(0).unwrap());
        }
        drop((legacy_decoded, compact_decoded, fast_decoded, batch));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn compact_schema_id_framing_round_trips_all_rtdb_logical_types_equivalently_to_full_ipc() {
        use arrow_array::{Array, Int64Array, MapArray, StringArray, StructArray, builder::StringDictionaryBuilder, types::Int8Type};
        use arrow_buffer::{NullBuffer, OffsetBuffer};
        use rtdb_storage_encoding::{decimal_text::DecimalValue, logical::{RunEndWidth, ScalarType, TimeUnit}, ordered::StructFields};

        let memory = MemoryBudget::new(32 << 20);
        let wide_decimal = Value::Decimal(DecimalValue::new((-451i128).to_be_bytes().to_vec(), 300, -130, 128).unwrap());
        let rows_by_col: Vec<(&str, LogicalType, Vec<Value>)> = vec![
            ("nulls", LogicalType::Null, vec![Value::Null, Value::Null]),
            ("bools", LogicalType::Scalar(ScalarType::Bool).maybe(), vec![Value::Bool(true), Value::Null]),
            ("i8s", LogicalType::Scalar(ScalarType::I8).maybe(), vec![Value::I8(-5), Value::I8(12)]),
            ("i16s", LogicalType::Scalar(ScalarType::I16), vec![Value::I16(-300), Value::I16(700)]),
            ("i32s", LogicalType::Scalar(ScalarType::I32), vec![Value::I32(-70_000), Value::I32(42)]),
            ("i64s", LogicalType::Scalar(ScalarType::I64).maybe(), vec![Value::I64(i64::MIN), Value::Null]),
            ("u8s", LogicalType::Scalar(ScalarType::U8), vec![Value::U8(0), Value::U8(255)]),
            ("u16s", LogicalType::Scalar(ScalarType::U16), vec![Value::U16(1), Value::U16(65535)]),
            ("u32s", LogicalType::Scalar(ScalarType::U32), vec![Value::U32(9), Value::U32(u32::MAX)]),
            ("u64s", LogicalType::Scalar(ScalarType::U64), vec![Value::U64(0), Value::U64(u64::MAX)]),
            ("f32s", LogicalType::Scalar(ScalarType::F32).maybe(), vec![Value::F32(-0.0), Value::F32(3.25)]),
            ("f64s", LogicalType::Scalar(ScalarType::F64).maybe(), vec![Value::F64(f64::from_bits(0x7ff8_0000_0000_1234)), Value::Null]),
            ("utf8", LogicalType::Scalar(ScalarType::Utf8).maybe(), vec![Value::Utf8("hello".into()), Value::Null]),
            ("bin", LogicalType::Scalar(ScalarType::Binary).maybe(), vec![Value::Binary(vec![1, 2, 3]), Value::Binary(Vec::new())]),
            ("fsb", LogicalType::Scalar(ScalarType::FixedSizeBinary(4)).maybe(), vec![Value::FixedSizeBinary(vec![9, 8, 7, 6]), Value::Null]),
            ("wide_dec", wide_decimal.logical_type().maybe(), vec![wide_decimal, Value::Null]),
            ("date_day", LogicalType::Scalar(ScalarType::DateDay).maybe(), vec![Value::DateDay(19_000), Value::Null]),
            ("date_milli", LogicalType::Scalar(ScalarType::DateMilli).maybe(), vec![Value::DateMilli(1_700_000_000_000), Value::Null]),
            ("ts_utc", LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }).maybe(),
                vec![Value::instant(123_456, TimeUnit::Microsecond, "UTC"), Value::Null]),
            ("uuid", LogicalType::Scalar(ScalarType::Uuid).maybe(), vec![Value::Uuid([0xAB; 16]), Value::Null]),
            ("uri", LogicalType::Scalar(ScalarType::Uri).maybe(), vec![Value::Uri("https://rtdb.example/item".into()), Value::Null]),
            ("kw", LogicalType::Scalar(ScalarType::Keyword).maybe(), vec![Value::Keyword("status/open".to_owned().into()), Value::Null]),
            ("list", LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element: Box::new(LogicalType::Scalar(ScalarType::I64)) }.maybe(),
                vec![Value::list(vec![Value::I64(1), Value::I64(2)]), Value::Null]),
            ("fixed_list", LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::FixedSizeList(2), element: Box::new(LogicalType::Scalar(ScalarType::F32)) }.maybe(),
                vec![Value::FixedSizeList(vec![Value::F32(1.0), Value::F32(-2.5)].into()), Value::Null]),
            ("struct", LogicalType::Struct([("a".to_owned(), LogicalType::Scalar(ScalarType::I64)), ("b".to_owned(), LogicalType::Scalar(ScalarType::Utf8))].into()).maybe(),
                vec![Value::Struct(StructFields::from([("a".into(), Value::I64(9)), ("b".into(), Value::Utf8("ok".into()))])), Value::Null]),
            ("union", LogicalType::from_legs([LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::Utf8)]),
                vec![Value::I64(11), Value::Utf8("branch".into())]),
            ("ree", LogicalType::RunEndEncoded { width: RunEndWidth::I16, value: Box::new(LogicalType::Scalar(ScalarType::I64)) },
                vec![Value::I64(5), Value::I64(5)]),
        ];

        let mut columns = Vec::with_capacity(rows_by_col.len() + 2);
        for (name, logical, values) in &rows_by_col {
            let field = Arc::new(rtdb_columnar::to_field(*name, logical).unwrap());
            let array = rtdb_columnar::copy_array(logical, values).unwrap();
            columns.push(Column::Arrow { array, field, logical: Some(logical.clone()) });
        }
        let entries = StructArray::from(vec![
            (Arc::new(ArrowField::new("key", DataType::Utf8, false)), Arc::new(StringArray::from(vec!["k"])) as ArrayRef),
            (Arc::new(ArrowField::new("value", DataType::Int64, true)), Arc::new(Int64Array::from(vec![Some(7)])) as ArrayRef),
        ]);
        let map_array: ArrayRef = Arc::new(MapArray::new(
            Arc::new(ArrowField::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::new(vec![0, 1, 1].into()),
            entries,
            Some(NullBuffer::from(vec![true, false])),
            false,
        ));
        let map_field = Arc::new(ArrowField::new("map_col", map_array.data_type().clone(), true));
        columns.push(Column::Arrow { array: map_array, field: map_field, logical: None });

        let mut dict_builder = StringDictionaryBuilder::<Int8Type>::new();
        dict_builder.append("alpha").unwrap();
        dict_builder.append("beta").unwrap();
        let dict_array: ArrayRef = Arc::new(dict_builder.finish());
        let dict_field = Arc::new(ArrowField::new("dict_labels", dict_array.data_type().clone(), false));
        columns.push(Column::Arrow { array: dict_array, field: dict_field, logical: None });

        let batch = ColumnBatch::settled(columns, 2, memory.reserve(4096).unwrap()).unwrap();
        let registry = SchemaRegistry::new();

        let mut full = FragmentBytes::new(&memory);
        encode_batch(&batch, &memory, &mut full).unwrap();

        let mut compact = FragmentBytes::new(&memory);
        encode_batch_compact(&batch, &registry, &memory, &mut compact).unwrap();

        let mut streamed = FragmentBytes::new(&memory);
        let mut emitted = BTreeSet::new();
        encode_batch_compact_stream(&batch, &mut emitted, &registry, &memory, &mut streamed).unwrap();
        encode_batch_compact_stream(&batch, &mut emitted, &registry, &memory, &mut streamed).unwrap();

        assert!(compact.as_slice().len() < full.as_slice().len() / 2);

        let full_decoded = decode_batches(full.into_ipc_buffer(), &memory).unwrap();
        let compact_decoded = decode_batches_with_schema(compact.into_ipc_buffer(), &registry, &memory).unwrap();
        let streamed_decoded = decode_batches(streamed.into_ipc_buffer(), &memory).unwrap();
        assert_eq!(full_decoded.len(), 1);
        assert_eq!(compact_decoded.len(), 1);
        assert_eq!(streamed_decoded.len(), 2);

        for decoded in [&compact_decoded[0], &streamed_decoded[0], &streamed_decoded[1]] {
            assert_eq!(decoded.len, full_decoded[0].len);
            assert_eq!(decoded.columns.len(), full_decoded[0].columns.len());
            let dict_col = decoded.columns.len() - 1;
            for col in 0..dict_col {
                for row in 0..decoded.len {
                    let expected = serde_json::to_vec(&full_decoded[0].columns[col].value(row).unwrap()).unwrap();
                    let actual = serde_json::to_vec(&decoded.columns[col].value(row).unwrap()).unwrap();
                    assert_eq!(actual, expected, "mismatch at col {col} row {row}");
                }
            }
            let Column::Arrow { array: expected_dict, .. } = &full_decoded[0].columns[dict_col] else { panic!("expected Arrow dict") };
            let Column::Arrow { array: actual_dict, .. } = &decoded.columns[dict_col] else { panic!("expected Arrow dict") };
            assert_eq!(actual_dict.as_ref(), expected_dict.as_ref());
        }
        drop((full_decoded, compact_decoded, streamed_decoded, batch));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn compact_decoder_supports_mixed_legacy_and_compact_frames_and_preserves_zero_copy() {
        use arrow_array::StringArray;

        let reply_memory = MemoryBudget::new(4 << 20);
        let memory = MemoryBudget::new(4 << 20);
        let registry = SchemaRegistry::new();

        let make_batch = |text: &str| {
            let column = Column::Arrow {
                array: Arc::new(StringArray::from(vec![text])),
                field: Arc::new(ArrowField::new("text", DataType::Utf8, false)),
                logical: None,
            };
            ColumnBatch::settled(vec![column], 1, memory.reserve(256).unwrap()).unwrap()
        };
        let b1 = make_batch("legacy-frame-payload");
        let b2 = make_batch("compact-ref-payload");
        let b3 = make_batch("compact-def-payload");

        let mut wire = FragmentBytes::new(&reply_memory);
        encode_batch(&b1, &memory, &mut wire).unwrap();
        encode_batch_compact(&b2, &registry, &memory, &mut wire).unwrap();
        let mut emitted = BTreeSet::new();
        encode_batch_compact_stream(&b3, &mut emitted, &registry, &memory, &mut wire).unwrap();
        drop((b1, b2, b3));

        let wire_addresses = wire.as_slice().as_ptr_range();
        let wire_charge = reply_memory.used_bytes();
        let decoded = decode_batches_with_schema(wire.into_ipc_buffer(), &registry, &memory).unwrap();
        assert_eq!(decoded.len(), 3);
        let retained_arrays: Vec<ArrayRef> = decoded.iter().map(|batch| {
            let Column::Arrow { array, .. } = &batch.columns[0] else { panic!("expected Arrow column") };
            Arc::clone(array)
        }).collect();
        drop(decoded);

        for (array, expected) in retained_arrays.iter().zip(["legacy-frame-payload", "compact-ref-payload", "compact-def-payload"]) {
            let text = array.as_any().downcast_ref::<StringArray>().unwrap().value(0);
            assert_eq!(text, expected);
            assert!(wire_addresses.contains(&text.as_ptr()), "expected zero-copy slice for {expected}");
        }
        assert_eq!(reply_memory.used_bytes(), wire_charge);
        drop(retained_arrays);
        assert_eq!(reply_memory.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn compact_decoder_fails_closed_on_unknown_schema_corrupt_headers_and_budget_exhaustion() {
        let source_memory = MemoryBudget::new(8 << 20);
        let memory = MemoryBudget::new(8 << 20);
        let batch = oltp_one_row_batch(&source_memory, 7, "Bob");
        let registry = SchemaRegistry::new();
        let empty = SchemaRegistry::new();

        let mut ref_frame = FragmentBytes::new(&source_memory);
        encode_batch_compact(&batch, &registry, &source_memory, &mut ref_frame).unwrap();
        let ref_bytes = ref_frame.as_slice().to_vec();

        let mut def_frame = FragmentBytes::new(&source_memory);
        let mut emitted = BTreeSet::new();
        encode_batch_compact_stream(&batch, &mut emitted, &registry, &source_memory, &mut def_frame).unwrap();
        let def_bytes = def_frame.as_slice().to_vec();

        let decode_with = |bytes: Vec<u8>, resolver: &dyn SchemaResolver, budget: &Arc<MemoryBudget>| {
            decode_batches_with_schema(received(&bytes, &source_memory), resolver, budget)
        };

        // 1. Unknown schema_id via both decode_batches and empty resolver.
        let err = decode_batches(received(&ref_bytes, &source_memory), &memory).err().unwrap();
        assert_eq!(err.code.name, "rtdb.query/fragment-decode");
        assert_eq!(memory.used_bytes(), 0);
        let err = decode_with(ref_bytes.clone(), &empty, &memory).err().unwrap();
        assert_eq!(err.code.name, "rtdb.query/fragment-decode");
        assert_eq!(memory.used_bytes(), 0);

        // 2. Corrupt compact headers: truncated, bad version, nonzero reserved, bad kind.
        let wrap_frame = |payload: &[u8]| {
            let mut v = (payload.len() as u64).to_be_bytes().to_vec();
            v.extend_from_slice(payload);
            v
        };
        let mut bad_version = ref_bytes.clone();
        bad_version[8 + 4] = 99;
        let mut bad_reserved = ref_bytes.clone();
        bad_reserved[8 + 6] = 1;
        let mut bad_kind = ref_bytes.clone();
        bad_kind[8 + 5] = 7;
        let mut tampered_def_id = def_bytes.clone();
        tampered_def_id[8 + 8] ^= 0xff;
        let mut bad_def_reserved = def_bytes.clone();
        bad_def_reserved[8 + 28] = 1;
        let mut truncated_body = ref_bytes[..ref_bytes.len() - 4].to_vec();
        let new_len = (truncated_body.len() - 8) as u64;
        truncated_body[..8].copy_from_slice(&new_len.to_be_bytes());
        let mut empty_ipc_body = ref_bytes[..8 + frames::HEADER].to_vec();
        empty_ipc_body.extend_from_slice(&IPC_END);
        let empty_len = (empty_ipc_body.len() - 8) as u64;
        empty_ipc_body[..8].copy_from_slice(&empty_len.to_be_bytes());

        // Smuggled legacy Arrow IPC Schema message inside compact REF frame body.
        let mut legacy = FragmentBytes::new(&source_memory);
        encode_batch(&batch, &source_memory, &mut legacy).unwrap();
        let mut smuggled_schema = ref_bytes[..8 + frames::HEADER].to_vec();
        smuggled_schema.extend_from_slice(&legacy.as_slice()[8..]);
        let smuggled_len = (smuggled_schema.len() - 8) as u64;
        smuggled_schema[..8].copy_from_slice(&smuggled_len.to_be_bytes());

        for corrupt in [
            wrap_frame(b"RTCS\x01\x01"),
            bad_version,
            bad_reserved,
            bad_kind,
            tampered_def_id,
            bad_def_reserved,
            truncated_body,
            empty_ipc_body,
            smuggled_schema,
        ] {
            let err = decode_with(corrupt, &registry, &memory).err().unwrap();
            assert_eq!(err.code.name, "rtdb.query/fragment-decode");
            assert_eq!(memory.used_bytes(), 0);
        }

        // 3. MemoryBudget exhaustion on decode leaves zero leaked bytes.
        let tight = MemoryBudget::new(128);
        let err = decode_with(ref_bytes.clone(), &registry, &tight).err().unwrap();
        assert_eq!(err.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(tight.used_bytes(), 0);

        // 4. MemoryBudget exhaustion on compact encode preserves prior completed frames.
        let encode_budget = MemoryBudget::new(ref_bytes.len() + 64);
        let mut out = FragmentBytes::new(&encode_budget);
        let prefix = b"prior-frame-prefix";
        out.write_all(prefix).unwrap();
        let err = encode_batch_compact(&batch, &registry, &encode_budget, &mut out).unwrap_err();
        assert_eq!(err.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(out.as_slice(), prefix);
        drop(out);
        assert_eq!(encode_budget.used_bytes(), 0);
    }

    #[test]
    fn table_schema_registry_and_multi_batch_self_contained_stream_amortize_schema_bytes() {
        let memory = MemoryBudget::new(16 << 20);
        let registry = SchemaRegistry::new();
        let first = oltp_one_row_batch(&memory, 1, "row-1");
        let registered = registry.register_arrow_batch_schema(&first).unwrap();
        registry.register_table_schema(42, 7, registered.wire_schema()).unwrap();
        assert_eq!(registry.resolve_table_schema(42, 7).unwrap().id(), registered.id());
        assert!(registry.resolve_table_schema(42, 8).is_none());

        let mut legacy_stream = FragmentBytes::new(&memory);
        let mut compact_stream = FragmentBytes::new(&memory);
        let mut emitted = BTreeSet::new();
        for i in 0..10 {
            let batch = oltp_one_row_batch(&memory, i, &format!("user-{i}"));
            encode_batch(&batch, &memory, &mut legacy_stream).unwrap();
            encode_batch_compact_stream(&batch, &mut emitted, &registry, &memory, &mut compact_stream).unwrap();
        }
        assert_eq!(emitted.len(), 1);
        assert!(compact_stream.as_slice().len() * 3 < legacy_stream.as_slice().len());

        let decoded = decode_batches(compact_stream.into_ipc_buffer(), &memory).unwrap();
        assert_eq!(decoded.len(), 10);
        for (i, batch) in decoded.iter().enumerate() {
            assert_eq!(batch.columns[0].value(0).unwrap(), Value::I64(i as i64));
            assert_eq!(batch.columns[2].value(0).unwrap(), Value::Utf8(format!("user-{i}")));
        }
        drop((decoded, legacy_stream, first));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn def_frame_populates_resolver_registry_so_separate_ref_frames_decode_across_wal_records() {
        let memory = MemoryBudget::new(16 << 20);
        let writer_registry = SchemaRegistry::new();
        let row1 = oltp_one_row_batch(&memory, 10, "alpha");
        let row2 = oltp_one_row_batch(&memory, 20, "beta");
        let registered = writer_registry.register_arrow_batch_schema(&row1).unwrap();

        let mut legacy = FragmentBytes::new(&memory);
        encode_batch(&row1, &memory, &mut legacy).unwrap();

        let mut emitted = BTreeSet::new();
        let mut def_frame = FragmentBytes::new(&memory);
        encode_batch_with_registered_schema_stream(&row1, &registered, &mut emitted, &memory, &mut def_frame).unwrap();
        let mut ref_frame = FragmentBytes::new(&memory);
        encode_batch_with_registered_schema_stream(&row2, &registered, &mut emitted, &memory, &mut ref_frame).unwrap();

        assert!(is_compact_def_frame(def_frame.as_slice()));
        assert!(is_compact_ref_frame(ref_frame.as_slice()));
        assert!(legacy.as_slice().len() - ref_frame.as_slice().len() > 1_000);

        let reader_registry = SchemaRegistry::new();
        assert!(reader_registry.is_empty());
        let d1 = decode_batches_with_schema(def_frame.into_ipc_buffer(), &reader_registry, &memory).unwrap();
        assert_eq!(reader_registry.len(), 1);
        let d2 = decode_batches_with_schema(ref_frame.into_ipc_buffer(), &reader_registry, &memory).unwrap();

        assert_eq!(d1[0].columns[0].value(0).unwrap(), Value::I64(10));
        assert_eq!(d1[0].columns[2].value(0).unwrap(), Value::Utf8("alpha".into()));
        assert_eq!(d2[0].columns[0].value(0).unwrap(), Value::I64(20));
        assert_eq!(d2[0].columns[2].value(0).unwrap(), Value::Utf8("beta".into()));
        drop((d1, d2, legacy, row1, row2));
        assert_eq!(memory.used_bytes(), 0);
    }
}
