use rtdb_unit_store::unit_store::UnitStore;
use rtdb_format::run_index::RunIndexRef;
use rtdb_fold_persisted::catalog::PublishRecord;
pub(crate) mod layout;
mod planner;
pub(crate) mod row_heap;

use rtdb_value::ordered::StructFields;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use async_trait::async_trait;
use arrow_schema::{DataType, SchemaRef};
use bytes::Bytes;
use rtdb_value::calendar::CivilDate;
use rtdb_columnar::{FundedBatch, from_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{event::{EncodedEvent, PageEvent}, batch::{EventBatch, compacted_event_schema, copy_compaction_batch}, ipc::{ArrowFile, ArrowFileWriter, inspect_file_reserved}, metadata::MetadataFile};
use rtdb_format::table_keys::TrieKey;
use rtdb_fold_persisted::PartitionValue;
use rtdb_fold_persisted::index::Maintained;
use rtdb_fold_persisted::meta::ForkCap;
use rtdb_store::ExpectedObject;
use rtdb_blob::key::ObjectKey;
use rtdb_blob::read_reservation::{ReadReservation, RetainedBytes};
use rtdb_unit_store::{HeldView, ReadContext};
use rtdb_value::{error::{BusyKind, Kind, Result}, time::EventOp, id::{Iid, StatsSeed, TableRef}, logical::{LogicalType, RunEndWidth, ScalarType}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use crate::{CompactionExecutor, CompactionJob, RecencyMode};
use crate::SnapshotSource;
use rtdb_fold_persisted::io::{open_input, read_page};
use rtdb_unit_store::artefact_io::{download_to, read_input_bytes, try_reserve_input_read};
use rtdb_scratch::{ScratchFile as SpilledFile, ScratchRegion as SpillRegion, ScratchWriter as SpillWriter};
use crate::compact::key::same_time_key;
pub use crate::compact::route::{RecencyPartition, recency_partition};
use crate::compact::step::{MergeStep, needs_same_time_resolution, resolve_same_time};

#[derive(Clone, Debug)]
pub struct MergeConfig {
    pub page_size: usize,
    pub within_file_recency_branching: bool,
    pub recency_partition: RecencyPartition,
    pub temporary_directory: PathBuf,
    /// Upper bound on temporary work per job. `u64::MAX` leaves it to the filesystem.
    pub temporary_byte_limit: u64,
}

impl Default for MergeConfig {
    fn default() -> Self { Self { page_size: 1024, within_file_recency_branching: false,
        recency_partition: RecencyPartition::Week, temporary_directory: std::env::temp_dir(), temporary_byte_limit: u64::MAX } }
}

#[derive(Clone)]
pub struct SegmentCompactor {
    pub(crate) store: Arc<UnitStore>,
    snapshots: Arc<dyn SnapshotSource>,
    pub(crate) memory: Arc<MemoryBudget>,
    pub(crate) config: MergeConfig,
    pub(crate) projections: Option<(Arc<Maintained>, Arc<rtdb_unit_store::cache::BufferPool>)>,
}

impl SegmentCompactor {
    pub fn new(store: Arc<UnitStore>, snapshots: Arc<dyn SnapshotSource>, memory: Arc<MemoryBudget>,
        config: MergeConfig) -> Result<Self> {
        if config.page_size == 0 || config.temporary_byte_limit == 0 { return Err(crate::invalid("Compaction page size and temporary byte limit must be positive")); }
        Ok(Self { store, snapshots, memory, config, projections: None })
    }

    pub(crate) fn with_projections(mut self, projections: Maintained, storage: Arc<rtdb_unit_store::cache::BufferPool>) -> Self {
        self.projections = Some((Arc::new(projections), storage));
        self
    }
}

/// One input as the merge reads it; `cap` is the fork cap of a fork ancestor's file, [`crate::CompactionInput::cap`].
struct InputSegment {
    key: TrieKey,
    data: PrimaryReader,
    cap: Option<ForkCap>,
    owned: Option<Arc<rtdb_value::cell::CellMask>>,
    redaction_input: crate::job::RedactionInput,
}

impl InputSegment {
    fn positioned(&self) -> bool {
        self.data.reader.schema().index_of(rtdb_format::event::EVENT_POSITION_FIELD).is_ok()
    }
}

struct InputMetadata {
    file: MetadataFile,
    _reservation: Arc<MemoryReservation>,
}

struct InputBytes(RetainedBytes);

impl AsRef<[u8]> for InputBytes {
    fn as_ref(&self) -> &[u8] { self.0.as_slice() }
}

struct LentWindow {
    bytes: Bytes,
    _charge: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for LentWindow {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

const RETAINED_INPUT_METADATA_BYTES: usize = 1024 * 1024;

pub(crate) struct MergeOutput {
    spill: Arc<SpillRegion>,
    part: Vec<u8>,
    pub(crate) recency: Option<CivilDate>,
    schema: OutputSchema,
    pages: MergePages,
    pub(crate) leaves: Vec<layout::Leaf>,
    /// The events this output holds, where the merge splits rows over several outputs and carries index sections, so
    /// each entry goes with the output holding the event that wrote it ([`crate::key_tables`]).
    pub(crate) written: Option<crate::key_tables::Written>,
    pub(crate) pruned_sections: Option<crate::key_tables::PrunedSections>,
}

enum MergePages {
    Retained(RetainedPages),
    Writing(ArrowFileWriter<SpillWriter>),
    Spilled(SpilledFile),
}

#[derive(Default)]
struct RetainedPages {
    batches: Vec<FundedBatch>,
    bytes: usize,
}

struct MergePlan {
    tasks: Vec<planner::Task>,
    source_precedence: Vec<usize>,
}

const RETAINED_MERGE_BYTES: usize = 2 * 1024 * 1024;
const RETAINED_MERGE_TASKS: usize = 16;

#[derive(Clone)]
struct OutputSchema {
    put: Option<Arc<StructFields<LogicalType>>>,
    iid_encoding: Option<RunEndWidth>,
    recency: bool,
    include_origins: bool,
    include_positions: bool,
    redacted_leg: bool,
}

impl OutputSchema {
    fn with_unit_redaction(mut self, job: &CompactionJob) -> Self {
        self.redacted_leg |= job.mask.as_ref().is_some_and(|mask| {
            rtdb_fold_persisted::snapshot::unit_mask_columns(mask, &job.table).iter().any(|&column| {
                self.put.as_ref().is_some_and(|fields| fields.contains_key(column))
            })
        });
        self
    }

    fn with_recency_layout(mut self, partition: Option<CivilDate>) -> Self {
        self.recency = partition.is_some();
        self.iid_encoding = self.recency.then_some(RunEndWidth::I32);
        self
    }

    fn supports_retention(&self) -> bool {
        // The spill codec can rewrite nested union slots before the final writer reads them.
        self.put.as_ref().is_none_or(|fields| {
            fields.iter().all(|(_, ty)| {
                let ty = match ty { LogicalType::Maybe(inner) => inner.as_ref(), _ => ty };
                matches!(ty, LogicalType::Scalar(ScalarType::Bool | ScalarType::I8 | ScalarType::I16
                    | ScalarType::I32 | ScalarType::I64 | ScalarType::U8 | ScalarType::U16
                    | ScalarType::U32 | ScalarType::U64 | ScalarType::F32 | ScalarType::F64
                    | ScalarType::Utf8 | ScalarType::Binary | ScalarType::FixedSizeBinary(1..)
                    | ScalarType::DateDay | ScalarType::DateMilli | ScalarType::Time { .. }
                    | ScalarType::Timestamp { .. } | ScalarType::Duration(_) | ScalarType::Uuid))
            })
        })
    }

    fn batch<E: EncodedEvent>(&self, events: &[E], memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
        let batch = copy_compaction_batch(events, self.put.as_deref().cloned(), self.iid_encoding, self.recency, self.redacted_leg, memory)?;
        if self.include_origins && batch.as_record_batch().column_by_name(rtdb_format::event::EVENT_ORIGIN_FIELD).is_none() {
            return rtdb_format::batch::append_origins(&batch, std::iter::repeat_n(None, events.len()), memory);
        }
        Ok(batch)
    }
    fn schema(&self) -> Result<SchemaRef> {
        let schema = compacted_event_schema(self.put.as_deref().cloned(), self.iid_encoding, self.recency, self.redacted_leg)?;
        let mut fields = schema.fields().to_vec();
        if self.include_origins { fields.push(Arc::new(rtdb_format::event::event_origin_field())); }
        if self.include_positions { fields.push(Arc::new(rtdb_format::event::event_position_field())); }
        Ok(Arc::new(arrow_schema::Schema::new(fields)))
    }
}

/// What encoding an event may hold at once: its document's decoded cells, and the event itself.
pub(crate) fn row_bytes(event: &PageEvent) -> Result<usize> {
    event.document_bytes()?.checked_add(event.entity_key().map_or(0, |key| key.len()))
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<PageEvent>() + 128)).ok_or_else(|| crate::invalid("Compaction row size overflow"))
}

fn event_reservation(memory: &Arc<MemoryBudget>, events: &[PageEvent], multiplier: usize) -> Result<Arc<MemoryReservation>> {
    let size = events.iter().try_fold(65_536usize, |size, event| size.checked_add(row_bytes(event)?).ok_or_else(|| crate::invalid("Compaction row size overflow")))?;
    memory.reserve(size.checked_mul(multiplier).ok_or_else(|| crate::invalid("Compaction allocation bound overflow"))?)
}

fn if_memory_available<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => Ok(None),
        Err(error) => Err(error),
    }
}

async fn open_metadata(
    shared: &Arc<UnitStore>, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>, size: u64,
    memory: &Arc<MemoryBudget>, retained_memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    publication: Option<(RunIndexRef, u64)>,
) -> Result<InputMetadata> {
    if cancellation.is_cancelled() { return Err(crate::closed()); }
    let store = shared.as_ref();
    let (file, inspected) = if let Ok(count) = usize::try_from(size)
        && count > 0 && count <= retained_memory.limit_bytes()
        && let Some(reservation) = try_reserve_input_read(store, key, count, retained_memory, memory)?
    {
        let bytes = read_input_bytes(store, key, 0, reservation, sealed, cancellation).await?;
        let mut cursor = Cursor::new(bytes.as_slice());
        if publication.is_some() || MetadataFile::has_point_prefix(&mut cursor)? {
            return open_run_metadata(Cursor::new(InputBytes(bytes)), memory, publication);
        }
        let inspected = match if_memory_available(inspect_file_reserved(&mut cursor, |bytes| memory.reserve(bytes)))? {
            Some(layout) => {
                if let Some(reservation) = memory.try_reserve(layout.full_allocation_bound()?) {
                    if cancellation.is_cancelled() { return Err(crate::closed()); }
                    let buffer = Bytes::from_owner(InputBytes(bytes)).into();
                    let file = ArrowFile::from_inspected_buffer(buffer, None, layout)?;
                    return Ok(InputMetadata { file: MetadataFile::read_file(file)?, _reservation: reservation });
                }
                Some(layout)
            }
            layout => layout,
        };
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        (spill_bytes(spill, bytes.as_slice())?, inspected)
    } else if store.keeps_scan_ranges(key) {
        let mut ranged = RangedInput::new(shared, key, size, memory, retained_memory, cancellation)?;
        if publication.is_some() || MetadataFile::has_point_prefix(&mut ranged)? {
            return open_run_metadata(ranged, memory, publication);
        }
        let layout = inspect_file_reserved(&mut ranged, |bytes| memory.reserve(bytes))?;
        let reservation = memory.reserve(layout.full_allocation_bound()?)?;
        let file = ranged.open(layout)?;
        return Ok(InputMetadata { file: MetadataFile::read_file(file)?, _reservation: reservation });
    } else {
        (download_spill(store, memory, key, spill, size, cancellation).await?, None)
    };
    if cancellation.is_cancelled() { return Err(crate::closed()); }
    let mut file = file.open().map_err(crate::invalid)?;
    if publication.is_some() || MetadataFile::has_point_prefix(&mut file)? {
        return open_run_metadata(file, memory, publication);
    }
    let layout = match inspected {
        Some(layout) => layout,
        None => inspect_file_reserved(&mut file, |bytes| memory.reserve(bytes))?,
    };
    let reservation = memory.reserve(layout.full_allocation_bound()?)?;
    let file = ArrowFile::from_inspected_reader(file, None, layout)?;
    Ok(InputMetadata { file: MetadataFile::read_file(file)?, _reservation: reservation })
}

fn open_run_metadata(
    reader: impl Read + Seek + Send + 'static, memory: &Arc<MemoryBudget>, publication: Option<(RunIndexRef, u64)>,
) -> Result<InputMetadata> {
    let opened = MetadataFile::read_reserved(reader, publication.as_ref().map(|(index, length)| (index, *length)), memory)?;
    Ok(InputMetadata { file: opened.file, _reservation: opened.reservation })
}

pub(crate) struct PrimaryReader {
    pub(crate) reader: ArrowFile,
    _opening: Arc<MemoryReservation>,
}

pub(crate) enum PrimaryData {
    File(File),
    Spilled(SpilledFile),
    Retained { bytes: Bytes, spill: Arc<SpillRegion> },
    Ranged(RangedInput),
}

/// The bytes a ranged input reads in one request, matching the disk cache's default extent.
const INPUT_WINDOW_BYTES: u64 = 1024 * 1024;

/// An object read in aligned windows from a store that keeps its scan ranges, so that the store's cache is the input's spill.
/// Holds a reusable read reservation, with separate funding for a window held by a decoded page.
/// Windows are fetched synchronously on the segment compactor's blocking worker.
pub(crate) struct RangedInput {
    store: Arc<UnitStore>,
    key: ObjectKey,
    size: u64,
    position: u64,
    window: Option<InputWindow>,
    reusable: Arc<MemoryReservation>,
    retention: Arc<MemoryBudget>,
    scratch: Option<Arc<MemoryReservation>>,
    cancellation: CancellationToken,
}

struct InputWindow {
    start: u64,
    bytes: Bytes,
    retained_bytes: usize,
    lent: Option<Bytes>,
}

impl RangedInput {
    fn new(
        store: &Arc<UnitStore>, key: &ObjectKey, size: u64, memory: &Arc<MemoryBudget>,
        retention: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Self> {
        let window = usize::try_from(size.min(INPUT_WINDOW_BYTES)).map_err(crate::invalid)?;
        let allocation = store.scan_range_allocation(key, window)?;
        let reusable = memory.reserve(allocation.retained_bytes.max(window))?;
        let scratch = (allocation.scratch_bytes > 0).then(|| memory.reserve(allocation.scratch_bytes)).transpose()?;
        Ok(Self { store: Arc::clone(store), key: key.clone(), size, position: 0, window: None, reusable,
            retention: Arc::clone(retention), scratch, cancellation: cancellation.clone() })
    }

    fn open(self, layout: rtdb_format::ipc::FileLayout) -> Result<ArrowFile> {
        if !layout.uncompressed || self.retention.limit_bytes() == 0 {
            return ArrowFile::from_inspected_reader(self, None, layout);
        }
        // SAFETY: the view and the reader use the same immutable window returned by the object's scan read.
        unsafe { ArrowFile::from_inspected_reader_with_retained_ranges(self, None, layout, Self::lend) }
    }

    fn window_at(&mut self, start: u64) -> Result<&mut InputWindow> {
        if self.window.as_ref().is_none_or(|window| window.start != start) {
            self.window = None;
            let count = (self.size - start).min(INPUT_WINDOW_BYTES) as usize;
            let retained_bytes = if count as u64 == self.size.min(INPUT_WINDOW_BYTES) {
                self.reusable.bytes()
            } else {
                self.store.scan_range_allocation(&self.key, count)?.retained_bytes.max(count)
            };
            let reservation = ReadReservation::funded(count, Arc::clone(&self.reusable), self.scratch.clone());
            let bytes = futures::executor::block_on(read_input_bytes(self.store.as_ref(), &self.key, start, reservation, None, &self.cancellation))?;
            self.window = Some(InputWindow { start, bytes: Bytes::from_owner(InputBytes(bytes)), retained_bytes, lent: None });
        }
        Ok(self.window.as_mut().expect("the window was fetched above"))
    }

    fn lend(&mut self, range: Range<u64>) -> Result<Option<Bytes>> {
        let start = range.start / INPUT_WINDOW_BYTES * INPUT_WINDOW_BYTES;
        if range.end > self.size || range.end - start > INPUT_WINDOW_BYTES { return Ok(None); }
        if self.cancellation.is_cancelled() { return Err(crate::closed()); }
        let offset = (range.start - start) as usize..(range.end - start) as usize;
        let retention = Arc::clone(&self.retention);
        let window = self.window_at(start)?;
        if window.bytes[offset.clone()].as_ptr().align_offset(std::mem::align_of::<u64>()) != 0 { return Ok(None); }
        if window.lent.is_none() {
            let Some(charge) = retention.try_reserve(window.retained_bytes) else { return Ok(None); };
            window.lent = Some(Bytes::from_owner(LentWindow { bytes: window.bytes.clone(), _charge: charge }));
        }
        Ok(window.lent.as_ref().map(|bytes| bytes.slice(offset)))
    }
}

impl Read for RangedInput {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() || self.position >= self.size { return Ok(0); }
        let start = self.position / INPUT_WINDOW_BYTES * INPUT_WINDOW_BYTES;
        let offset = (self.position - start) as usize;
        let window = self.window_at(start).map_err(std::io::Error::other)?;
        let count = out.len().min(window.bytes.len() - offset);
        out[..count].copy_from_slice(&window.bytes[offset..offset + count]);
        self.position += count as u64;
        Ok(count)
    }
}

impl Seek for RangedInput {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.position = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(offset) => self.size.checked_add_signed(offset),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
        }.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "Seek outside a ranged input"))?;
        Ok(self.position)
    }
}

fn spill_bytes(spill: &Arc<SpillRegion>, bytes: &[u8]) -> Result<SpilledFile> {
    let mut writer = spill.create().map_err(crate::invalid)?;
    writer.write_all(bytes).map_err(crate::invalid)?;
    writer.finish().map_err(crate::invalid)
}

async fn download_spill(
    store: &UnitStore, memory: &Arc<MemoryBudget>, key: &ObjectKey, spill: &Arc<SpillRegion>,
    size: u64, cancellation: &CancellationToken,
) -> Result<SpilledFile> {
    spill.check_capacity(size).map_err(crate::invalid)?;
    let mut writer = spill.create().map_err(crate::invalid)?;
    download_to(store, memory, key, &mut writer, size, cancellation).await?;
    writer.finish().map_err(crate::invalid)
}

pub(crate) fn primary_data_budget(memory: &Arc<MemoryBudget>) -> Arc<MemoryBudget> {
    const RETAINED_PRIMARY_BYTES: usize = 1024 * 1024;
    memory.scope_with_limit(RETAINED_PRIMARY_BYTES.min(memory.limit_bytes() / 8))
}

impl PrimaryData {
    pub(crate) async fn stored(
        store: &UnitStore, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Self> {
        if let Some(input) = Self::retained(store, key, sealed, spill, size, memory, retained, cancellation).await? { return Ok(input); }
        Ok(Self::Spilled(download_spill(store, memory, key, spill, size, cancellation).await?))
    }

    /// Like `stored`, but an input too large to retain is read in windows where `store` keeps its scan ranges, rather than downloaded to `spill`.
    pub(crate) async fn cached(
        store: &Arc<UnitStore>, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Self> {
        if let Some(input) = Self::retained(store.as_ref(), key, sealed, spill, size, memory, retained, cancellation).await? { return Ok(input); }
        if store.keeps_scan_ranges(key) { return Ok(Self::Ranged(RangedInput::new(store, key, size, memory, retained, cancellation)?)); }
        Ok(Self::Spilled(download_spill(store.as_ref(), memory, key, spill, size, cancellation).await?))
    }

    async fn retained(
        store: &UnitStore, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        if let Ok(count) = usize::try_from(size)
            && count > 0 && count <= retained.limit_bytes()
        {
            if let Some(reservation) = try_reserve_input_read(store, key, count, retained, memory)? {
                let bytes = read_input_bytes(store, key, 0, reservation, sealed, cancellation).await?;
                return Ok(Some(Self::Retained { bytes: Bytes::from_owner(InputBytes(bytes)), spill: spill.clone() }));
            }
        }
        Ok(None)
    }

    /// A retained read may replay its consumer, so that consumer owns all partial work.
    pub(crate) fn read<T>(
        self, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
        mut consume: impl FnMut(PrimaryReader) -> Result<T>,
    ) -> Result<T> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let file = match self {
            Self::File(file) => {
                let (reader, opening) = open_input(file, memory)?;
                return consume(PrimaryReader { reader, _opening: opening });
            }
            Self::Spilled(file) => file,
            Self::Ranged(mut ranged) => {
                let layout = inspect_file_reserved(&mut ranged, |bytes| memory.reserve(bytes))?;
                let opening = memory.reserve(layout.opening_allocation_bound()?)?;
                let reader = ranged.open(layout)?;
                return consume(PrimaryReader { reader, _opening: opening });
            }
            Self::Retained { bytes, spill } => {
                let inspected = inspect_file_reserved(&mut Cursor::new(bytes.as_ref()), |bytes| memory.reserve(bytes));
                if let Some(layout) = if_memory_available(inspected)?
                    && layout.dictionary_encoded_bytes == 0
                {
                    let result = (|| {
                        let opening = memory.reserve(layout.opening_allocation_bound()?)?;
                        let reader = ArrowFile::from_inspected_buffer(bytes.clone().into(), None, layout)?;
                        consume(PrimaryReader { reader, _opening: opening })
                    })();
                    if let Some(value) = if_memory_available(result)? { return Ok(value); }
                }
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                spill_bytes(&spill, &bytes)?
            }
        };
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let (reader, opening) = open_input(file.open().map_err(crate::invalid)?, memory)?;
        consume(PrimaryReader { reader, _opening: opening })
    }
}

fn decoded_bound(batch: &arrow_array::RecordBatch) -> Result<usize> {
    let mut bytes = batch.get_array_memory_size().checked_mul(2).and_then(|bytes| bytes.checked_add(65_536)).ok_or_else(|| crate::invalid("Decoded event allocation overflow"))?;
    let mut arrays: Vec<_> = batch.columns().iter().map(|array| array.to_data()).collect();
    while let Some(array) = arrays.pop() {
        bytes = bytes.checked_add(array.len().checked_mul(256).ok_or_else(|| crate::invalid("Decoded event allocation overflow"))?).ok_or_else(|| crate::invalid("Decoded event allocation overflow"))?;
        arrays.extend(array.child_data().iter().cloned());
    }
    Ok(bytes)
}

fn merged_put_schema(inputs: &[InputSegment]) -> Result<Option<StructFields<LogicalType>>> {
    let mut puts = Vec::new();
    for input in inputs {
        let schema = input.data.reader.schema();
        let op = schema.field_with_name("op").map_err(crate::invalid)?;
        let DataType::Union(fields, _) = op.data_type() else { return Err(crate::invalid("Input event schema lacks operation union")); };
        if let Some((_, field)) = fields.iter().find(|(_, field)| field.name() == "put" && !matches!(field.data_type(), DataType::Struct(fields) if fields.is_empty())) {
            puts.push(from_field(field)?);
        }
    }
    if puts.is_empty() { return Ok(None); }
    let LogicalType::Struct(fields) = LogicalType::join_all(&puts) else { return Err(crate::invalid("Merged put schema is not a struct")); };
    Ok(Some(fields))
}

#[async_trait]
impl CompactionExecutor for SegmentCompactor {
    async fn execute(&self, job: &CompactionJob, cancellation: &CancellationToken) -> Result<PublishRecord> {
        let snapshot = self.snapshots.snapshot();
        let view = HeldView::new(snapshot.clone());
        let read_ctx = ReadContext::foreground().with_held_view(view);
        let mut executor = self.clone();
        executor.store = Arc::new(executor.store.with_read_context(&read_ctx));
        let job = job.clone();
        let cancellation = cancellation.child_token();
        let _cancel_on_drop = cancellation.clone().drop_guard();
        let work = async move {
            executor.execute_job(&job, snapshot, &cancellation).await
        };
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || runtime.block_on(work)).await.map_err(|error| {
            rtdb_value::error::Anomaly::from_code(crate::errors::COMPACTION_WORKER, format!("Compaction worker failed: {error}"))
        })?
    }
}

impl SegmentCompactor {
    async fn execute_job(&self, job: &CompactionJob, snapshot: Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<PublishRecord> {
        let entry = snapshot.table_catalog().entry(&job.table).cloned().ok_or_else(|| crate::invalid("Compaction table has no recorded slug"))?;
        if job.horizon.is_some() && job.carries_sections() && self.projections.is_none() {
            return Err(crate::invalid("A pruning merge must derive the index sections from the rows it keeps"));
        }
        let mut retained_data = primary_data_budget(&self.memory);
        let mut retained_metadata = self.memory.scope_with_limit(RETAINED_INPUT_METADATA_BYTES.min(self.memory.limit_bytes() / 8));
        let outputs = loop {
            let spill = SpillRegion::in_directory(&self.config.temporary_directory, self.config.temporary_byte_limit).map_err(crate::invalid)?;
            match self.merge_inputs(job, &entry.slug, &spill, &retained_data, &retained_metadata, cancellation).await {
                Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted))
                    && (retained_data.peak_bytes() > 0 || retained_metadata.peak_bytes() > 0) => {
                    if cancellation.is_cancelled() { return Err(crate::closed()); }
                    retained_data = self.memory.scope_with_limit(0);
                    retained_metadata = self.memory.scope_with_limit(0);
                }
                result => break result?,
            }
        };
        self.publish_outputs(job, &entry, outputs, &snapshot.snapshot(), cancellation).await
    }

    async fn merge_inputs(&self, job: &CompactionJob, slug: &rtdb_format::table_keys::TableSlug, spill: &Arc<SpillRegion>,
        retained_data: &Arc<MemoryBudget>, retained_metadata: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<Vec<MergeOutput>> {
        let mut inputs = Vec::new();
        let mut metadata = Vec::new();
        for input in &job.inputs {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let key = input.trie().key.clone();
            let data_key = input.trie().data_key(slug)?;
            let meta_key = input.trie().metadata_key(slug)?;
            let (data_object, metadata_object) = (input.data_object(), input.metadata_object());
            // An input this node's cache lacks may come whole from a zone peer before the reads below.
            for (key, expected) in [(&data_key, &data_object), (&meta_key, &metadata_object)] {
                self.store.prefetch_sealed(key, expected).await.map_err(crate::invalid)?;
            }
            let data_size = self.store.head(&data_key).await.map_err(crate::invalid)?.size;
            let metadata_size = self.store.head(&meta_key).await.map_err(crate::invalid)?.size;
            let data = PrimaryData::cached(&self.store, &data_key, Some(&data_object), spill,
                data_size, &self.memory, retained_data, cancellation).await?;
            metadata.push(open_metadata(&self.store, &meta_key, Some(&metadata_object), spill,
                metadata_size, &self.memory, retained_metadata, cancellation, None).await?);
            let data = data.read(&self.memory, cancellation, Ok)?;
            inputs.push(InputSegment {
                key, data, cap: input.cap(), owned: input.trie().owned.clone(), redaction_input: input.redaction_input(),
            });
        }
        let include_origins = inputs.iter().any(|input| input.data.reader.schema().index_of(rtdb_format::event::EVENT_ORIGIN_FIELD).is_ok());
        if inputs.iter().any(|input| input.data.reader.schema().index_of(rtdb_format::event::ENTITY_KEY_FIELD).is_ok()) {
            return Err(crate::invalid("Compaction input carries the retired owned event layout"));
        }
        let tasks = planner::plan(&metadata, &job.part)?;
        drop(metadata);
        let include_positions = self.require_position_layout(job, &mut inputs, &tasks, cancellation)?;
        let redacted_leg = inputs.iter().any(|input| {
            let schema = input.data.reader.schema();
            let Ok(op) = schema.field_with_name("op") else { return false };
            matches!(op.data_type(), DataType::Union(legs, _) if legs.iter().any(|(_, leg)| leg.name() == "redacted"))
        });
        let put = merged_put_schema(&inputs)?.map(Arc::new);
        let mut sources: Vec<_> = (0..inputs.len()).collect();
        sources.sort_by(|&left, &right| inputs[left].key.scan_precedence().cmp(&inputs[right].key.scan_precedence()));
        let mut source_precedence = vec![0; inputs.len()];
        for (priority, source) in sources.into_iter().enumerate() {
            source_precedence[source] = priority;
        }
        let initial_recency = if job.recency_mode == RecencyMode::Partition { None } else { job.output.recency() };
        let initial_schema = OutputSchema {
            put, iid_encoding: None, recency: false, include_origins, include_positions, redacted_leg,
        }.with_unit_redaction(job).with_recency_layout(initial_recency);
        let retain_multiple = job.recency_mode == RecencyMode::Preserve
            && (2..=RETAINED_MERGE_TASKS).contains(&tasks.len());
        let mut retain = initial_schema.supports_retention() && (tasks.len() == 1 || retain_multiple);
        let plan = MergePlan { tasks, source_precedence };
        let rebuild = self.projections.as_ref().map(|(projections, _)| {
            let keys = projections.keys.iter().filter(|key| key.table == job.table
                && (job.horizon.is_some() || rtdb_index::occupancy::is_occupancy(key))).collect::<Vec<_>>();
            (projections.as_ref(), keys)
        }).filter(|(_, keys)| !keys.is_empty());
        loop {
            let mut initial = MergeOutput::pending(spill.clone(), initial_recency, &job.part, initial_schema.clone());
            if rebuild.is_some() {
                initial.pruned_sections = Some(crate::key_tables::PrunedSections::new(&self.memory)?);
            }
            if job.horizon.is_none() && job.recency_mode == RecencyMode::Partition && (job.carries_sections()
                || self.projections.as_ref().is_some_and(|(projections, _)| projections.keys.iter().any(|key| key.table == job.table)))
            {
                initial.written = Some(crate::key_tables::Written::new(&self.memory)?);
            }
            if !retain {
                initial.start_spill(&self.memory, cancellation)?;
            }
            match self.merge_tasks(job, &mut inputs, &plan, initial, rebuild.as_ref(), cancellation).await {
                // The next task can run out of scratch before it can spill the retained pages.
                Err(error) if retain && retain_multiple && error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => {
                    if cancellation.is_cancelled() { return Err(crate::closed()); }
                    retain = false;
                }
                result => return result,
            }
        }
    }

    fn require_position_layout(
        &self, job: &CompactionJob, inputs: &mut [InputSegment], tasks: &[planner::Task], cancellation: &CancellationToken,
    ) -> Result<bool> {
        let positioned = inputs.iter().any(InputSegment::positioned);
        if !positioned || inputs.iter().all(InputSegment::positioned) { return Ok(positioned); }
        // A mixed layout still refuses. Identify a closed legacy assertion before returning the layout error.
        if job.mask.as_ref().is_some_and(|mask| mask.has_closed_units()) {
            for task in tasks {
                let path = if job.part.len() > task.path.len() { &job.part } else { &task.path };
                for page in &task.pages {
                    if cancellation.is_cancelled() { return Err(crate::closed()); }
                    let input = &mut inputs[page.segment];
                    if !input.positioned() {
                        self.masked_page(job, input, page.page, path, &mut Vec::new())?;
                    }
                }
            }
        }
        Err(crate::invalid("Positioned history cannot mix with unpositioned primary pages"))
    }

    fn masked_page(
        &self, job: &CompactionJob, input: &mut InputSegment, page: usize, path: &[u8],
        charges: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Vec<PageEvent>> {
        let batch = read_page(&mut input.data.reader, page, &self.memory)?;
        let _decoded = self.memory.reserve(decoded_bound(batch.as_record_batch())?)?;
        let mut events = EventBatch::new(batch.as_record_batch().clone())?.page_events()?;
        // A fork ancestor's file shows the fork none of its assertions above the cap, as every read skips them;
        // its erases stay, as reads apply them. This runs before every other rule, so none of them sees a
        // capped event.
        if let Some(cap) = input.cap {
            events.retain(|event| !cap.hides(&event.header()));
        }
        // A masked input's rows outside its mask are another file's (SHARD-v2 R60 P1 §5): dropped before every
        // other rule, erases included, so the output carries no mask and no masked-out row needs an erase witness.
        if let Some(owned) = &input.owned {
            events.retain(|event| owned.holds(rtdb_value::cell::Cell::At(event.header().iid.cell())));
        }
        if input.key.level() == 0 && needs_same_time_resolution(&events) {
            let (resolved, reservations) = resolve_same_time(&events, &self.memory)?;
            events = resolved;
            charges.extend(reservations);
        }
        events.retain(|event| planner::matches_path(event.iid, path));
        if let Some(mask) = &job.mask {
            let mut retained = 0;
            for row in 0..events.len() {
                let event = &mut events[row];
                let Some(op) = rtdb_fold_persisted::snapshot::masked_event_op(mask, &job.table, event.header(), || {
                    rtdb_fold_persisted::catalog::erasure_units_of(&job.table, event, &self.memory)
                })? else { continue };
                if op == EventOp::Redacted && event.header().position.is_none() && event.origin().is_none() {
                    return Err(input.redaction_input.refusal());
                }
                event.op = op;
                events.swap(row, retained);
                retained += 1;
            }
            events.truncate(retained);
        }
        charges.push(event_reservation(&self.memory, &events, 2)?);
        Ok(events)
    }

    async fn merge_tasks(&self, job: &CompactionJob, inputs: &mut [InputSegment], plan: &MergePlan, initial: MergeOutput,
        rebuild: Option<&(&Maintained, Vec<&rtdb_index::section::SectionKey>)>, cancellation: &CancellationToken) -> Result<Vec<MergeOutput>> {
        let historical_ceiling = initial.recency.map(|date| {
            partition_ceiling(date).ok_or_else(|| crate::invalid("Historical output partition is outside the timestamp range"))
        }).transpose()?;
        let mut outputs = vec![initial];
        for task in &plan.tasks {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let mut rows = Vec::new();
            let mut charges = Vec::new();
            let mut erase_times = BTreeMap::new();
            let mut pages = Vec::with_capacity(task.pages.len());
            let path = if job.part.len() > task.path.len() { &job.part } else { &task.path };
            for page in &task.pages {
                let input = &mut inputs[page.segment];
                let events = self.masked_page(job, input, page.page, path, &mut charges)?;
                pages.push((page.segment, events));
            }
            for (segment, events) in pages {
                if job.recency_mode == RecencyMode::Partition || job.horizon.is_some() {
                    for event in events.iter().filter(|event| event.header().op == EventOp::Erase) {
                        if let std::collections::btree_map::Entry::Vacant(entry) = erase_times.entry(same_time_key(event)) {
                            entry.insert((self.memory.reserve(512)?, 0usize));
                        }
                    }
                }
                rows.push(planner::PageRows { source_precedence: plan.source_precedence[segment], events });
            }
            for event in rows.iter().flat_map(|page| &page.events) {
                if let Some((_, events)) = erase_times.get_mut(&same_time_key(event)) { *events += 1; }
            }
            erase_times.retain(|_, (_, events)| *events > 1);
            let mut heap = planner::RowHeap::new(&rows)?;
            let mut step = MergeStep::new(job.horizon);
            let mut buckets: BTreeMap<usize, Vec<PageEvent>> = BTreeMap::new();
            let mut bucket_charges = Vec::new();
            while let Some((stream, row)) = heap.next() {
                let event = &rows[stream].events[row];
                let Some(recency) = step.visit(event, || erase_times.contains_key(&same_time_key(event)), &self.memory)? else { continue; };
                let date = if job.recency_mode == RecencyMode::Partition {
                    historical_partition(recency, self.config.recency_partition)?
                } else {
                    None
                };
                let target = if let Some(date) = date {
                    if let Some(index) = outputs.iter().position(|output| output.recency == Some(date)) { index }
                    else {
                        if matches!(outputs[0].pages, MergePages::Retained(_)) {
                            outputs[0].start_spill(&self.memory, cancellation)?;
                        }
                        let index = outputs.len();
                        let schema = outputs[0].schema.clone().with_recency_layout(Some(date));
                        let mut output = MergeOutput::pending(outputs[0].spill.clone(), Some(date), &job.part, schema);
                        if outputs[0].written.is_some() {
                            output.written = Some(crate::key_tables::Written::new(&self.memory)?);
                        }
                        if outputs[0].pruned_sections.is_some() {
                            output.pruned_sections = Some(crate::key_tables::PrunedSections::new(&self.memory)?);
                        }
                        output.start_spill(&self.memory, cancellation)?;
                        outputs.push(output);
                        index
                    }
                } else { 0 };
                bucket_charges.push(self.memory.reserve(row_bytes(event)?.checked_mul(2).ok_or_else(|| crate::invalid("Output row allocation overflow"))?)?);
                let mut event = event.clone();
                event.recency = match (outputs[target].schema.recency, job.recency_mode) {
                    (false, _) => None,
                    (true, RecencyMode::Partition) => Some(recency),
                    (true, RecencyMode::Preserve) => {
                        let ceiling = historical_ceiling.ok_or_else(|| crate::invalid("Historical output has no recency ceiling"))?;
                        let source = &inputs[task.pages[stream].segment];
                        Some(preserved_recency(event.recency, source.key.recency(), ceiling)?)
                    }
                };
                if let Some(written) = &mut outputs[target].written {
                    written.insert(&event)?;
                }
                buckets.entry(target).or_default().push(event);
            }
            drop(step);
            if let Some((projections, keys)) = rebuild {
                self.derive_pruned_sections(projections, keys, &mut outputs, &buckets)?;
            }
            for (index, events) in buckets {
                outputs[index].write(&events, task.path.clone(), &self.config, &self.memory, cancellation)?;
            }
            tokio::task::yield_now().await;
        }
        Ok(outputs)
    }

    /// Merge tasks partition the IID space. Group the retained events across recency outputs within each task,
    /// then derive each output's own contributions using that complete retained history.
    fn derive_pruned_sections(
        &self, projections: &Maintained, keys: &[&rtdb_index::section::SectionKey], outputs: &mut [MergeOutput],
        buckets: &BTreeMap<usize, Vec<PageEvent>>,
    ) -> Result<()> {
        let mut histories = BTreeMap::<_, Vec<_>>::new();
        let mut output_events = Vec::with_capacity(buckets.len());
        let mut charges = Vec::with_capacity(buckets.len());
        for (&index, events) in buckets {
            let charge = event_reservation(&self.memory, events, 2)?;
            let batch = outputs[index].schema.batch(events, &self.memory)?;
            let page = EventBatch::new(batch.as_record_batch().clone())?;
            let stored = (0..events.len()).map(|row| page.read_event(row)).collect::<Result<Vec<_>>>()?;
            for event in &stored {
                histories.entry(event.iid).or_default().push(event.clone());
            }
            output_events.push((index, stored));
            charges.push(charge);
        }
        for history in histories.values_mut() {
            history.sort_by_key(|event| std::cmp::Reverse((event.system_from, event.header().version().transaction_version().0, event.header().ordinal())));
        }
        for (index, events) in output_events {
            let output = outputs[index].pruned_sections.as_mut().expect("pruned outputs have section admission");
            for &key in keys {
                let section = projections.derivation.derive(key, &events, &histories)?;
                output.extend(key.clone(), section)?;
            }
        }
        Ok(())
    }
}

fn partition_ceiling(date: CivilDate) -> Option<Timestamp> {
    if date.year() < 0 {
        return None;
    }
    date.epoch_day().checked_mul(86_400_000_000).map(Timestamp)
}

fn historical_partition(recency: Timestamp, partition: RecencyPartition) -> Result<Option<CivilDate>> {
    if recency == Timestamp::MAX {
        return Ok(None);
    }
    let date = recency_partition(recency, partition)?;
    Ok(partition_ceiling(date).map(|_| date))
}

fn preserved_recency(stored: Option<Timestamp>, source: Option<CivilDate>, ceiling: Timestamp) -> Result<Timestamp> {
    let bound = stored.or_else(|| source.and_then(partition_ceiling))
        .ok_or_else(|| crate::invalid("Historical input has no representable recency bound"))?;
    if bound > ceiling {
        return Err(crate::invalid("Historical recency exceeds the output partition"));
    }
    Ok(bound)
}

impl MergeOutput {
    fn pending(spill: Arc<SpillRegion>, recency: Option<CivilDate>, part: &[u8], schema: OutputSchema) -> Self {
        Self {
            spill, part: part.to_vec(), recency, schema, pages: MergePages::Retained(RetainedPages::default()),
            leaves: Vec::new(), written: None, pruned_sections: None,
        }
    }

    fn start_spill(&mut self, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let MergePages::Retained(retained) = &mut self.pages else { return Err(crate::invalid("Merge spill already started")); };
        let writer = ArrowFileWriter::new_reserved_sink(self.spill.create().map_err(crate::invalid)?, self.schema.schema()?.as_ref(), memory)?;
        let batches = std::mem::take(&mut retained.batches);
        self.pages = MergePages::Writing(writer);
        for batch in batches {
            self.spill_page(&batch, memory, cancellation)?;
        }
        Ok(())
    }

    fn write(&mut self, events: &[PageEvent], path: Vec<u8>, config: &MergeConfig, memory: &Arc<MemoryBudget>,
        cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        if events.is_empty() { return Ok(()); }
        let candidate = if let MergePages::Retained(retained) = &mut self.pages && events.len() <= config.page_size {
            // Appended origin columns can hold separate buffer reservations.
            let page_memory = memory.scope();
            let batch = self.schema.batch(events, &page_memory)?;
            let bytes = page_memory.used_bytes();
            if bytes <= RETAINED_MERGE_BYTES - retained.bytes
                && batch.as_record_batch().schema() == self.schema.schema()?
            {
                retained.bytes += bytes;
                retained.batches.push(batch);
                self.record_leaf(path, events);
                return Ok(());
            }
            retained.batches.is_empty().then_some(batch)
        } else { None };
        if matches!(self.pages, MergePages::Retained(_)) { self.start_spill(memory, cancellation)?; }
        let batch = match candidate { Some(batch) => batch, None => self.schema.batch(events, memory)? };
        self.spill_page(&batch, memory, cancellation)?;
        self.record_leaf(path, events);
        Ok(())
    }

    fn spill_page(&mut self, batch: &FundedBatch, memory: &Arc<MemoryBudget>,
        cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let MergePages::Writing(writer) = &mut self.pages else { return Err(crate::invalid("Merge file already ended")); };
        writer.write_event_page(batch.as_record_batch(), memory)
    }

    fn record_leaf(&mut self, path: Vec<u8>, events: &[PageEvent]) {
        self.leaves.push(layout::Leaf { page: self.leaves.len(), path, rows: events.len(), min_recency: events.iter().filter_map(|event| event.recency).min(), max_recency: events.iter().filter_map(|event| event.recency).max() });
    }

    pub(crate) fn finish(mut self, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<Self> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        if matches!(&self.pages, MergePages::Retained(retained) if retained.batches.is_empty()) {
            self.start_spill(memory, cancellation)?;
        }
        self.pages = match self.pages {
            MergePages::Writing(writer) => MergePages::Spilled(writer.finish()?.finish().map_err(crate::invalid)?),
            pages => pages,
        };
        Ok(self)
    }

    pub(crate) fn normalize(mut self, table: &rtdb_value::id::TableRef, config: &MergeConfig, memory: &Arc<MemoryBudget>, seed: StatsSeed,
        cancellation: &CancellationToken) -> Result<layout::Normalized> {
        let result = layout::normalize(&self, table, config, memory, seed, cancellation);
        if !matches!(self.pages, MergePages::Retained(_)) || !result.as_ref().is_err_and(|error| error.is(&Kind::Busy(BusyKind::ResourceExhausted))) {
            return result;
        }
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        self.start_spill(memory, cancellation)?;
        layout::normalize(&self.finish(memory, cancellation)?, table, config, memory, seed, cancellation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_unit_store::artefact_io::create_file;
    use rtdb_format::event::StoredOperation;
    use rtdb_format::event::StoredEvent;
    use rtdb_format::batch::build_event_batch;
    use rtdb_value::{id::Iid, time::Interval, value::Value};

    fn redaction_input() -> crate::job::RedactionInput {
        use rtdb_value::object::{ObjectName, ObjectSpace};
        crate::job::RedactionInput::new(ObjectName { space: ObjectSpace::from_bytes([1; 32]), seq: 3 }, [3; 32])
    }

    fn spill_region(limit: u64) -> Arc<SpillRegion> {
        SpillRegion::in_directory(&std::env::temp_dir(), limit).unwrap()
    }

    #[test]
    fn layout_uses_recency_and_iid_runs_for_every_historical_partition() {
        let plain = OutputSchema { put: None, iid_encoding: None, recency: false, include_origins: false, include_positions: false, redacted_leg: false };
        let partition = CivilDate::from_ymd(1970, 1, 5).unwrap();
        let historical = plain.clone().with_recency_layout(Some(partition)).schema().unwrap();
        let current = plain.with_recency_layout(None).schema().unwrap();
        assert!(historical.field_with_name("_recency").is_ok());
        assert!(matches!(historical.field_with_name("_iid").unwrap().data_type(), DataType::RunEndEncoded(_, _)));
        assert!(current.field_with_name("_recency").is_err());
        assert_eq!(current.field_with_name("_iid").unwrap().data_type(), &DataType::FixedSizeBinary(16));
    }

    #[test]
    fn layout_preserves_stored_recency_and_fills_an_unknown_bound_from_the_source() {
        let source = CivilDate::from_ymd(1970, 1, 5).unwrap();
        let ceiling = Timestamp(4 * 86_400_000_000);
        assert_eq!(preserved_recency(Some(Timestamp(17)), Some(source), ceiling).unwrap(), Timestamp(17));
        assert_eq!(preserved_recency(None, Some(source), ceiling).unwrap(), ceiling);
        assert!(preserved_recency(Some(Timestamp(ceiling.0 + 1)), Some(source), ceiling).is_err());
    }

    #[test]
    fn layout_keeps_an_unrepresentable_historical_partition_current() {
        assert_eq!(historical_partition(Timestamp(Timestamp::MAX.0 - 1), RecencyPartition::Week).unwrap(), None);
        assert_eq!(historical_partition(Timestamp(1), RecencyPartition::Week).unwrap(),
            Some(CivilDate::from_ymd(1970, 1, 5).unwrap()));
    }

    #[tokio::test]
    async fn compact_retains_erase_in_current_without_an_admitted_floor() -> Result<()> {
        use rtdb_value::coord::Version;

        let memory = MemoryBudget::new(8 << 20);
        let compactor = SegmentCompactor::new(
            rtdb_unit_store::memory::writer(),
            Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
            Arc::clone(&memory),
            MergeConfig::default(),
        )?;
        let rows = [(3, StoredOperation::Delete), (2, StoredOperation::Erase), (1, StoredOperation::Delete)].map(|(time, operation)| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([0; 16]), system_from: Timestamp(time), valid_time: Interval::ALL, recency: None, operation,
        });
        let batch = build_event_batch(&rows, None, None)?;
        let bytes: Arc<[u8]> = rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch))?.into();
        let plan = MergePlan {
            tasks: vec![planner::Task {
                path: Vec::new(), pages: vec![planner::Page { segment: 0, page: 0 }],
            }],
            source_precedence: vec![0],
        };
        let schema = OutputSchema { put: None, iid_encoding: None, recency: false, include_origins: false, include_positions: false, redacted_leg: false };
        for (table, recency_mode) in [
            (TableRef::new("xt", "idempotency_receipts"), RecencyMode::Preserve),
            (TableRef::new("public", "docs"), RecencyMode::Partition),
        ] {
            let data = PrimaryReader { _opening: memory.reserve(bytes.len())?, reader: ArrowFile::open(Arc::clone(&bytes), None)? };
            let mut inputs = [InputSegment { data, key: TrieKey::l0(Version(3))?, cap: None, owned: None, redaction_input: redaction_input() }];
            let job = CompactionJob {
                table, base: Version(4), inputs: Vec::new(), part: Vec::new(),
                output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode,
                absorbs_erase: None, horizon: None, certifies_pruning: false, mask: None, purge: None,
            };
            let initial = MergeOutput::pending(spill_region(0), None, &[], schema.clone());
            let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, &CancellationToken::new()).await?;
            let [current] = output.as_slice() else { panic!("expected one current output") };
            let MergePages::Retained(pages) = &current.pages else { panic!("expected a retained page") };
            let [page] = pages.batches.as_slice() else { panic!("expected one page") };
            let events = EventBatch::new(page.as_record_batch().clone())?;
            assert_eq!(current.recency, None);
            assert_eq!(events.len(), 2);
            assert_eq!(events.read_event(0)?, rows[0]);
            assert_eq!(events.read_event(1)?, rows[1]);
        }
        Ok(())
    }

    /// The events one `Preserve` merge of `rows`, as a single level-0 input, writes under `horizon`.
    async fn merged_under(rows: &[StoredEvent], horizon: Option<Timestamp>) -> Result<Vec<StoredEvent>> {
        merged_capped(rows, horizon, None).await
    }

    /// [`merged_under`], with the input a fork ancestor's file read under `cap`.
    async fn merged_capped(rows: &[StoredEvent], horizon: Option<Timestamp>, cap: Option<ForkCap>) -> Result<Vec<StoredEvent>> {
        use rtdb_value::coord::Version;

        let memory = MemoryBudget::new(8 << 20);
        let compactor = SegmentCompactor::new(
            rtdb_unit_store::memory::writer(),
            Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
            Arc::clone(&memory),
            MergeConfig::default(),
        )?;
        let batch = build_event_batch(rows, None, None)?;
        let bytes: Arc<[u8]> = rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch))?.into();
        let plan = MergePlan {
            tasks: vec![planner::Task { path: Vec::new(), pages: vec![planner::Page { segment: 0, page: 0 }] }],
            source_precedence: vec![0],
        };
        let schema = OutputSchema { put: None, iid_encoding: None, recency: false, include_origins: false,
            include_positions: rows.iter().any(|row| row.position.is_some()), redacted_leg: false };
        let data = PrimaryReader { _opening: memory.reserve(bytes.len())?, reader: ArrowFile::open(Arc::clone(&bytes), None)? };
        let mut inputs = [InputSegment { data, key: TrieKey::l0(Version(3))?, cap, owned: None, redaction_input: redaction_input() }];
        let job = CompactionJob {
            table: TableRef::new("xt", "idempotency_receipts"), base: Version(4), inputs: Vec::new(), part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
            absorbs_erase: None, horizon, certifies_pruning: false, mask: None, purge: None,
        };
        let initial = MergeOutput::pending(spill_region(0), None, &[], schema);
        let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, &CancellationToken::new()).await?;
        let [current] = output.as_slice() else { panic!("expected one current output") };
        let MergePages::Retained(pages) = &current.pages else { return Ok(Vec::new()) };
        let mut events = Vec::new();
        for page in &pages.batches {
            let batch = EventBatch::new(page.as_record_batch().clone())?;
            for index in 0..batch.len() {
                events.push(batch.read_event(index)?);
            }
        }
        Ok(events)
    }

    /// The `_units` column of a typed table (`rtdb_typed::model::UNITS`), which this crate does not depend on.
    const UNITS_COLUMN: &str = "_units";

    #[tokio::test]
    async fn a_closed_legacy_assertion_refuses_its_input_before_publication() -> Result<()> {
        use rtdb_fold_core::erasure::LineageErasures;
        use rtdb_value::{coord::Version, error::{Anomaly, IncorrectKind}, position::TxId, time::EventPosition, unit_digest::UnitDigest};

        let memory = MemoryBudget::new(8 << 20);
        let compactor = SegmentCompactor::new(
            rtdb_unit_store::memory::writer(),
            Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
            Arc::clone(&memory), MergeConfig::default(),
        )?;
        let units = Value::list(vec![Value::Binary(b"closed".to_vec())]);
        let fields = StructFields::from([(UNITS_COLUMN.into(), units.logical_type())]);
        let event = StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid::MIN, system_from: Timestamp(10),
            commit_position: 0, valid_time: Interval::from_micros(20, 30)?, recency: None,
            operation: StoredOperation::Put(StructFields::from([(UNITS_COLUMN.into(), units)])),
        };
        let batch = build_event_batch(std::slice::from_ref(&event), Some(fields.clone()), None)?;
        let bytes: Arc<[u8]> = rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch))?.into();
        let data = PrimaryReader { _opening: memory.reserve(bytes.len())?, reader: ArrowFile::open(bytes, None)? };
        let input = redaction_input();
        let mut inputs = [InputSegment { data, key: TrieKey::l0(Version(3))?, cap: None, owned: None, redaction_input: input }];
        let plan = MergePlan {
            tasks: vec![planner::Task { path: Vec::new(), pages: vec![planner::Page { segment: 0, page: 0 }] }],
            source_precedence: vec![0],
        };
        let mut mask = LineageErasures::default();
        mask.close_units([UnitDigest::of(b"closed").0], Timestamp(40));
        let job = CompactionJob {
            table: TableRef::new("public", "docs"), base: Version(5), inputs: Vec::new(), part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
            absorbs_erase: None, horizon: None, certifies_pruning: false, mask: Some(Arc::new(mask)), purge: Some(Timestamp(30)),
        };
        let schema = OutputSchema {
            put: Some(Arc::new(fields.clone())), iid_encoding: None, recency: false,
            include_origins: false, include_positions: false, redacted_leg: false,
        }.with_unit_redaction(&job);
        let initial = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
        let refused = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, &CancellationToken::new())
            .await.err().expect("the unidentified assertion refuses publication");
        assert_eq!(refused.kind, Kind::Incorrect(IncorrectKind::UnidentifiedRedaction));
        let carried: Anomaly = serde_json::from_slice(&serde_json::to_vec(&refused).unwrap()).unwrap();
        assert_eq!(crate::job::RedactionInput::refused(&carried), Some(input));

        let positioned = StoredEvent { position: Some(EventPosition { transaction: TxId(4), ordinal: 1 }), ..event };
        let batch = build_event_batch(&[positioned], Some(fields), None)?;
        let bytes: Arc<[u8]> = rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch))?.into();
        let data = PrimaryReader { _opening: memory.reserve(bytes.len())?, reader: ArrowFile::open(bytes, None)? };
        let [legacy] = inputs;
        let mut mixed = [legacy, InputSegment { data, key: TrieKey::l0(Version(4))?, cap: None, owned: None, redaction_input: input }];
        let refused = compactor.require_position_layout(&job, &mut mixed, &plan.tasks, &CancellationToken::new()).unwrap_err();
        assert_eq!(crate::job::RedactionInput::refused(&refused), Some(input));
        Ok(())
    }

    #[tokio::test]
    async fn a_closed_unit_reads_as_erased_before_and_after_compaction() -> Result<()> {
        use rtdb_fold_core::{erasure::LineageErasures, temporal::{HistoryResolver, ResolvedImage}};
        use rtdb_fold_persisted::{catalog::unit_fingerprint, snapshot::masked_stored_event};
        use rtdb_value::{coord::Version, position::TxId, time::{EventPosition, TemporalBounds}, unit_digest::UnitDigest};

        let memory = MemoryBudget::new(8 << 20);
        let compactor = SegmentCompactor::new(
            rtdb_unit_store::memory::writer(),
            Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
            Arc::clone(&memory),
            MergeConfig::default(),
        )?;
        let units_type = Value::List(vec![Value::Binary(vec![1])].into()).logical_type();
        let fields = StructFields::from([(UNITS_COLUMN.into(), units_type)]);
        let row = |n: u8, units: &[&[u8]]| StoredEvent {
            position: Some(EventPosition { transaction: TxId(3), ordinal: u64::from(n) }),
            origin: None, commit_position: 0, entity_key: None, iid: Iid([n; 16]),
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([(
                UNITS_COLUMN.into(), Value::List(units.iter().map(|unit| Value::Binary(unit.to_vec())).collect::<Vec<_>>().into()),
            )])),
        };
        let closed = StoredEvent { valid_time: Interval::from_micros(20, 30)?, ..row(1, &[b"gone", b"shared"]) };
        let older = StoredEvent {
            system_from: Timestamp(9), position: Some(EventPosition { transaction: TxId(2), ordinal: 1 }),
            ..row(1, &[b"kept"])
        };
        let rows = [closed.clone(), older, row(2, &[b"kept", b"shared"]), row(3, &[b"other", b"gone"])];
        let batch = build_event_batch(&rows, Some(fields.clone()), None)?;
        let input_page = EventBatch::new(batch.clone())?;
        let original = (0..input_page.len()).map(|row| input_page.read_event(row)).collect::<Result<Vec<_>>>()?;
        let bytes: Arc<[u8]> = rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch))?.into();
        let plan = MergePlan {
            tasks: vec![planner::Task { path: Vec::new(), pages: vec![planner::Page { segment: 0, page: 0 }] }],
            source_precedence: vec![0],
        };
        let mut erased = LineageErasures::default();
        erased.close_units([UnitDigest::of(b"gone").0], Timestamp(100));
        let erased = Arc::new(erased);
        let data = PrimaryReader { _opening: memory.reserve(bytes.len())?, reader: ArrowFile::open(Arc::clone(&bytes), None)? };
        let mut inputs = [InputSegment { data, key: TrieKey::l0(Version(3))?, cap: None, owned: None, redaction_input: redaction_input() }];
        let job = CompactionJob {
            table: TableRef::new("public", "docs"), base: Version(5), inputs: Vec::new(), part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
            absorbs_erase: None, horizon: None, certifies_pruning: false, mask: Some(Arc::clone(&erased)), purge: Some(Timestamp(5)),
        };
        let cancellation = CancellationToken::new();
        let schema = OutputSchema {
            put: Some(Arc::new(fields)), iid_encoding: None, recency: false,
            include_origins: false, include_positions: true, redacted_leg: false,
        }.with_unit_redaction(&job);
        let mut initial = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
        initial.start_spill(&memory, &cancellation)?;
        let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, &cancellation).await?;
        let [current] = <[MergeOutput; 1]>::try_from(output).ok().expect("expected one current output");
        let current = current.finish(&memory, &cancellation)?;
        let normalized = current.normalize(&job.table, &MergeConfig::default(), &memory, rtdb_keys::memory::stats_seed(), &cancellation)?;
        let mut file = ArrowFile::open(normalized.data.read_all().map_err(crate::invalid)?.into(), None)?;
        let mut merged = Vec::new();
        for page in 0..file.page_count() {
            let events = EventBatch::new(file.read_page(page)?)?;
            for index in 0..events.len() { merged.push(events.read_event(index)?); }
        }
        let answer = |events: &[StoredEvent], valid_at| -> Result<_> {
            let bounds = TemporalBounds { valid_time: Interval::at(Timestamp(valid_at))?, system_time: Interval::at(Timestamp(110))? };
            let mut resolver = HistoryResolver::new_in(bounds, true, Arc::clone(&memory));
            let mut images = Vec::new();
            for event in events.iter().filter(|event| event.iid == closed.iid) {
                if let Some(event) = masked_stored_event(&erased, &job.table, event.clone()) {
                    resolver.visit_winners(&event.header(), |image, _| {
                        images.push(image);
                        Ok(())
                    })?;
                }
            }
            Ok(images)
        };
        for (valid_at, image) in [(25, ResolvedImage::Erased), (35, ResolvedImage::Value)] {
            let before = answer(&original, valid_at)?;
            assert_eq!(before, [image]);
            assert_eq!(answer(&merged, valid_at)?, before);
        }
        assert_eq!(merged[0], StoredEvent { operation: StoredOperation::Redacted, ..closed });
        assert_eq!(merged[3], StoredEvent { operation: StoredOperation::Redacted, ..rows[3].clone() });
        let held = |unit: &[u8]| normalized.unit_set.contains(unit_fingerprint(&UnitDigest::of(unit).0));
        assert!(held(b"kept") && held(b"shared"), "the units of the rows that remain stay in the set");
        assert!(!held(b"gone") && !held(b"other"), "no unit of a removed version stays in the output's set");
        Ok(())
    }

    #[tokio::test]
    async fn an_erasure_rewrite_recomputes_the_bounds_and_bloom_its_erased_rows_set() -> Result<()> {
        use rtdb_format::{bloom::BloomFilter, metadata::MetadataNode};
        use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
        use rtdb_value::coord::Version;

        let memory = MemoryBudget::new(8 << 20);
        let compactor = SegmentCompactor::new(
            rtdb_unit_store::memory::writer(),
            Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
            Arc::clone(&memory),
            MergeConfig::default(),
        )?;
        let fields = StructFields::from([
            ("value".into(), LogicalType::Scalar(ScalarType::I64)), ("name".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ]);
        let row = |n: u8, value: i64, name: &str| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([n; 16]),
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(value)), ("name".into(), Value::Utf8(name.into()))])),
        };
        let rows = [row(1, -100, "lowest"), row(2, 5, "kept"), row(3, 7, "kept"), row(4, 100, "highest")];
        let batch = build_event_batch(&rows, Some(fields.clone()), None)?;
        let bytes: Arc<[u8]> = rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch))?.into();
        let plan = MergePlan {
            tasks: vec![planner::Task { path: Vec::new(), pages: vec![planner::Page { segment: 0, page: 0 }] }],
            source_precedence: vec![0],
        };
        let schema = OutputSchema { put: Some(Arc::new(fields)), iid_encoding: None, recency: false, include_origins: false, include_positions: false, redacted_leg: false };
        let table = TableRef::new("public", "docs");
        let mut erased = LineageErasures::default();
        erased.erase_through(&table, Iid([1; 16]), EraseMark { time: Timestamp(10), version: 0, ordinal: u64::MAX });
        erased.erase_through(&table, Iid([4; 16]), EraseMark { time: Timestamp(10), version: 0, ordinal: u64::MAX });
        erased.read_own_through(Some(5));
        let input = crate::job::tests::input(1, rtdb_format::trie::FileClass::Current, None);
        assert!(input.admitted() < Version(5), "the input is tainted by the erase");
        let data = PrimaryReader { _opening: memory.reserve(bytes.len())?, reader: ArrowFile::open(Arc::clone(&bytes), None)? };
        let mut inputs = [InputSegment { data, key: TrieKey::l0(Version(3))?, cap: None, owned: None, redaction_input: redaction_input() }];
        let job = CompactionJob {
            table, base: Version(5), inputs: vec![input], part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
            absorbs_erase: Some(Version(5)), horizon: None, certifies_pruning: false, mask: Some(Arc::new(erased)), purge: None,
        };
        let initial = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
        let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, &CancellationToken::new()).await?;
        let [current] = <[MergeOutput; 1]>::try_from(output).ok().expect("expected one current output");
        let normalized = current.normalize(&rtdb_value::id::TableRef::new("public", "rows"), &MergeConfig::default(), &memory, rtdb_keys::memory::stats_seed(), &CancellationToken::new())?;
        let metadata = MetadataFile::read_reader(normalized.metadata.open().map_err(crate::invalid)?)?;
        let leaves: Vec<_> = metadata.nodes().iter()
            .filter_map(|node| match node { MetadataNode::Leaf { columns, .. } => Some(columns), _ => None }).collect();
        let [columns] = leaves.as_slice() else { panic!("expected one page") };
        let statistics = columns.statistics()?;
        let value = statistics.root_column("value").expect("the page records its value column");
        assert_eq!((value.bound("numbers", "min"), value.bound("numbers", "max")), (Some(5.0), Some(7.0)),
            "the bounds the erased rows set are recomputed from the rows that remain");
        let name = statistics.root_column("name").and_then(|column| column.bloom()).expect("the page records a bloom of its names");
        let bloom = BloomFilter::from_bytes(name)?;
        assert!(bloom.contains_value(&Value::Utf8("kept".into()), rtdb_keys::memory::stats_seed())?);
        for erased in ["lowest", "highest"] {
            assert!(!bloom.contains_value(&Value::Utf8(erased.into()), rtdb_keys::memory::stats_seed())?, "the bloom no longer holds {erased}");
        }
        Ok(())
    }

    fn versions(operations: &[(i64, StoredOperation)]) -> Vec<StoredEvent> {
        operations.iter().map(|(time, operation)| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([0; 16]), system_from: Timestamp(*time), valid_time: Interval::ALL, recency: None, operation: operation.clone(),
        }).collect()
    }

    #[tokio::test]
    async fn compaction_keeps_versions_superseded_at_the_time_floor() -> Result<()> {
        use rtdb_value::{position::TxId, time::EventPosition};

        let rows = versions(&[(40, StoredOperation::Delete), (20, StoredOperation::Delete), (10, StoredOperation::Delete)]);
        assert_eq!(merged_under(&rows, None).await?, rows, "without a horizon every version is kept");
        assert_eq!(merged_under(&rows, Some(Timestamp(25))).await?, rows[..2],
            "a read at 25 or later sees the version from 20 or the one from 40, never the one from 10");
        assert_eq!(merged_under(&rows, Some(Timestamp(20))).await?, rows);
        assert_eq!(merged_under(&rows, Some(Timestamp(19))).await?, rows, "a read at 19 still sees the version from 10");
        let mut tied = versions(&[(20, StoredOperation::Delete), (20, StoredOperation::Delete), (10, StoredOperation::Delete)]);
        for (row, version) in tied.iter_mut().zip([3, 2, 1]) {
            row.position = Some(EventPosition { transaction: TxId(version), ordinal: 1 });
        }
        assert_eq!(merged_under(&tied, Some(Timestamp(20))).await?, tied);
        assert_eq!(merged_under(&tied, Some(Timestamp(21))).await?, tied[..1]);
        Ok(())
    }

    #[tokio::test]
    async fn a_capped_input_rewrite_excludes_later_versions_at_the_caps_time() -> Result<()> {
        use rtdb_value::{position::TxId, time::EventPosition};

        let mut rows = versions(&[(20, StoredOperation::Delete), (20, StoredOperation::Delete)]);
        for (row, version) in rows.iter_mut().zip([3, 2]) {
            row.position = Some(EventPosition { transaction: TxId(version), ordinal: 1 });
        }
        let cap = ForkCap { at: 3, position: 2, system_time: Timestamp(20) };
        assert_eq!(merged_capped(&rows, None, Some(cap)).await?, merged_under(&rows[1..], None).await?);
        Ok(())
    }

    #[tokio::test]
    async fn a_capped_input_merges_as_if_its_assertions_above_the_cap_were_never_written_and_keeps_its_erases() -> Result<()> {
        let rows = versions(&[
            (50, StoredOperation::Delete), (40, StoredOperation::Erase), (20, StoredOperation::Delete), (10, StoredOperation::Delete),
        ]);
        let cap = |time| Some(ForkCap { at: 3, position: 1, system_time: Timestamp(time) });
        for horizon in [None, Some(Timestamp(45)), Some(Timestamp(15))] {
            assert_eq!(merged_capped(&rows, horizon, cap(20)).await?, merged_under(&rows[1..], horizon).await?,
                "under {horizon:?}, the assertion at 50 is the parent's after the cut and the erase at 40 still reaches the fork");
        }
        assert_eq!(merged_capped(&rows, None, cap(5)).await?, merged_under(&rows[1..2], None).await?,
            "a cap below every assertion leaves only the erase");
        Ok(())
    }

    #[tokio::test]
    async fn a_horizon_keeps_a_finite_valid_version_still_current_in_system_time() -> Result<()> {
        let mut rows = versions(&[(10, StoredOperation::Delete)]);
        rows[0].valid_time = Interval::from_micros(1, 5)?;
        assert_eq!(merged_under(&rows, Some(Timestamp(25))).await?, rows);
        Ok(())
    }

    #[tokio::test]
    async fn a_horizon_requires_supersession_of_every_valid_slice() -> Result<()> {
        let mut rows = versions(&[(20, StoredOperation::Delete), (10, StoredOperation::Delete)]);
        rows[0].valid_time = Interval::from_micros(2, 5)?;
        rows[1].valid_time = Interval::from_micros(1, 5)?;
        assert_eq!(merged_under(&rows, Some(Timestamp(25))).await?, rows);

        rows[0].valid_time = rows[1].valid_time;
        assert_eq!(merged_under(&rows, Some(Timestamp(25))).await?, rows[..1]);
        Ok(())
    }

    #[tokio::test]
    async fn a_horizon_lowered_to_a_holds_floor_keeps_the_versions_the_hold_reads() -> Result<()> {
        let rows = versions(&[(40, StoredOperation::Delete), (20, StoredOperation::Delete), (10, StoredOperation::Delete)]);
        assert_eq!(merged_under(&rows, Some(Timestamp(15))).await?, rows,
            "under a history floor of 25 and a hold decided under a floor of 15, the version a read at 15 sees survives");
        Ok(())
    }

    #[tokio::test]
    async fn a_horizon_above_an_erase_keeps_its_marker() -> Result<()> {
        let rows = versions(&[(30, StoredOperation::Delete), (20, StoredOperation::Erase), (10, StoredOperation::Delete)]);
        let merged = merged_under(&rows, Some(Timestamp(35))).await?;
        assert!(merged.contains(&rows[1]), "the erase marker masks older files' versions until they are rewritten");
        assert!(merged.contains(&rows[0]), "the version in force at the horizon is kept");
        assert!(!merged.contains(&rows[2]));
        Ok(())
    }

    #[tokio::test]
    async fn an_erase_marker_above_the_horizon_survives_a_rewrite_of_its_newer_file_while_an_older_file_holds_an_earlier_event() -> Result<()> {
        // The older file's version from 10 is in no input: only the marker in the newer file masks it.
        let newer = versions(&[(30, StoredOperation::Delete), (20, StoredOperation::Erase)]);
        let merged = merged_under(&newer, Some(Timestamp(35))).await?;
        assert!(merged.contains(&newer[1]), "the marker survives while an older file still holds an earlier event");
        assert!(merged.contains(&newer[0]));
        Ok(())
    }

    #[test]
    fn default_compaction_spill_has_no_fixed_disk_quota() {
        let previous_limit = 16 * 1024 * 1024 * 1024;
        let spill = spill_region(MergeConfig::default().temporary_byte_limit);
        assert!(spill.check_capacity(previous_limit + 1).is_ok());
    }

    #[test]
    fn a_memory_refusal_is_recognised_by_its_kind_not_its_code() {
        let refused = MemoryBudget::new(1).reserve(2).map(drop);
        assert_eq!(if_memory_available(refused).unwrap(), None);
        let storage = rtdb_value::error::Anomaly::from_code(rtdb_value::error::Code::new("rtdb.storage/memory-limit", rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)), "full");
        assert_eq!(if_memory_available::<()>(Err(storage)).unwrap(), None);
        let code_only = rtdb_value::error::Anomaly::from_code(rtdb_value::error::Code::new("rtdb/memory-budget-exceeded", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "a code alone is not a refusal");
        assert_eq!(if_memory_available::<()>(Err(code_only)).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
        assert!(MemoryBudget::new(1).try_reserve(2).is_none());
    }

    /// `bytes` published as a sealed unit on a memory leaf, and its key.
    async fn published_input(bytes: Bytes) -> Result<(Arc<rtdb_unit_store::unit_store::UnitStore>, ObjectKey)> {
        let store = rtdb_unit_store::memory::writer();
        let key = ObjectKey::new("~objects/merge/data.arrow")?;
        let name = rtdb_unit_store::unit_name::UnitName::new(key.clone())?;
        let stored = store.put_unit(&name, &rtdb_format::ipc::pages::ARROW_FILE, bytes).await?;
        assert!(stored.sealed.unwrap().pages >= 3);
        Ok((store, key))
    }

    #[tokio::test]
    async fn compaction_primary_inputs_spill_at_the_shared_cap_and_release_bytes_before_output() -> Result<()> {
        let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))]);
        let event = StoredEvent {
            position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(17))])),
        };
        let page = build_event_batch(&[event], Some(fields.clone()), None)?;
        let bytes = Bytes::from(rtdb_format::ipc::write_file(page.schema_ref(), std::slice::from_ref(&page))?);
        let size = bytes.len();
        let (store, key) = published_input(bytes).await?;
        let spill = spill_region(size as u64);
        let memory = MemoryBudget::new(8 << 20);
        let retained = memory.scope_with_limit(size);
        let cancellation = CancellationToken::new();
        let first = PrimaryData::stored(store.as_ref(), &key, None, &spill, size as u64, &memory, &retained, &cancellation).await?;
        assert!(spill.check_capacity(size as u64).is_ok());
        let second = PrimaryData::stored(store.as_ref(), &key, None, &spill, size as u64, &memory, &retained, &cancellation).await?;
        let mut first = first.read(&memory, &cancellation, Ok)?;
        let mut second = second.read(&memory, &cancellation, Ok)?;
        assert!(spill.check_capacity(1).is_err());
        assert_eq!(retained.used_bytes(), size);

        let batch = read_page(&mut first.reader, 0, &memory)?;
        let spilled = read_page(&mut second.reader, 0, &memory)?;
        assert_eq!(batch.as_record_batch(), spilled.as_record_batch());
        let events = EventBatch::new(batch.as_record_batch().clone())?.page_events()?;
        let output = copy_compaction_batch(&events, Some(fields), None, false, false, &memory)?;
        drop((first, second, batch, spilled));
        assert!(spill.check_capacity(size as u64).is_ok());
        assert_eq!(retained.used_bytes(), size);
        drop(events);
        assert_eq!(retained.used_bytes(), 0);
        assert_eq!(EventBatch::new(output.as_record_batch().clone())?.header(0)?.system_from, Timestamp(10));
        drop(output);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn primary_input_replays_its_consumer_from_spill_after_memory_pressure() -> Result<()> {
        let page = build_event_batch(&[StoredEvent {
            position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None, operation: StoredOperation::Delete,
        }], None, None)?;
        let bytes = Bytes::from(rtdb_format::ipc::write_file(page.schema_ref(), std::slice::from_ref(&page))?);
        let size = bytes.len();
        let (store, key) = published_input(bytes).await?;
        let spill = spill_region(size as u64);
        let memory = MemoryBudget::new(8 << 20);
        let retained = primary_data_budget(&memory);
        let cancellation = CancellationToken::new();
        let data = PrimaryData::stored(store.as_ref(), &key, None, &spill, size as u64,
            &memory, &retained, &cancellation).await?;
        let mut attempts = 0;
        data.read(&memory, &cancellation, |mut input| {
            attempts += 1;
            let batch = read_page(&mut input.reader, 0, &memory)?;
            if attempts == 1 {
                assert!(spill.check_capacity(size as u64).is_ok());
                assert_eq!(retained.used_bytes(), size);
                memory.reserve(memory.limit_bytes() - memory.used_bytes() + 1)?;
            }
            assert!(spill.check_capacity(1).is_err());
            assert_eq!(retained.used_bytes(), 0);
            let header = EventBatch::new(batch.as_record_batch().clone())?.header(0)?;
            assert_eq!(header.op, EventOp::Delete);
            assert_eq!(header.system_from, Timestamp(10));
            Ok(())
        })?;
        assert_eq!(attempts, 2);
        assert!(spill.check_capacity(size as u64).is_ok());
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    /// A store of the sealed units of a memory leaf read through `cache`, holding `bytes` published as the unit `key`.
    async fn disk_cached_unit(cache: &Arc<rtdb_read_tiers::DiskCache>, key: &ObjectKey, bytes: Bytes) -> Result<Arc<UnitStore>> {
        let units = rtdb_unit_store::memory::units().with_disk_cache(Arc::clone(cache), ObjectKey::new("db")?);
        rtdb_unit_store::memory::publisher(&units, rtdb_keys::names::LineageId([4; 16]))
            .put_unit(&rtdb_unit_store::unit_name::UnitName::new(key.clone())?, &rtdb_format::ipc::pages::ARROW_FILE, bytes).await?;
        Ok(Arc::new(units))
    }

    #[tokio::test]
    async fn cached_compaction_pages_retain_one_funded_window_after_refill() -> Result<()> {
        use arrow_array::{ArrayRef, RecordBatch, StringArray};

        let page = |value: &str| RecordBatch::try_from_iter([("value", Arc::new(StringArray::from(vec![value])) as ArrayRef)]).map_err(crate::invalid);
        let first = page("first")?;
        let second = page("second")?;
        let crossing = page(&"x".repeat(INPUT_WINDOW_BYTES as usize))?;
        let last = page("last")?;
        let options = arrow_ipc::writer::IpcWriteOptions::try_new(64, false, arrow_ipc::MetadataVersion::V5).map_err(crate::invalid)?;
        let mut writer = arrow_ipc::writer::FileWriter::try_new_with_options(Vec::new(), first.schema_ref(), options).map_err(crate::invalid)?;
        for page in [&first, &second, &crossing, &last] { writer.write(page).map_err(crate::invalid)?; }
        let bytes = Bytes::from(writer.into_inner().map_err(crate::invalid)?);
        let size = bytes.len() as u64;
        let tail_bytes = (size - INPUT_WINDOW_BYTES) as usize;
        let key = ObjectKey::new("~objects/merge/data.arrow")?;
        let directory = tempfile::tempdir().map_err(crate::invalid)?;
        let cache = rtdb_read_tiers::DiskCache::open(directory.path().join("cache"), 16 << 20, MemoryBudget::new(16 << 20), rtdb_effects::system::monotonic())?;
        let store = disk_cached_unit(&cache, &key, bytes).await?;
        let memory = MemoryBudget::new(32 << 20);
        let window_bytes = INPUT_WINDOW_BYTES as usize;
        let retained = primary_data_budget(&memory);
        let cancellation = CancellationToken::new();
        let spill = spill_region(0);

        for full_window_declined in [false, true] {
            let occupied = full_window_declined.then(|| retained.reserve(1)).transpose()?;
            let earlier_pages_retained = if full_window_declined { 0 } else { window_bytes };
            let last_page_retained = if full_window_declined { tail_bytes } else { 0 };
            let occupied_bytes = usize::from(full_window_declined);
            let data = PrimaryData::cached(&store, &key, None, &spill, size, &memory, &retained, &cancellation).await?;
            assert!(matches!(data, PrimaryData::Ranged(_)));
            let (first_read, second_read, crossing_read, last_read) = {
                let memory = Arc::clone(&memory);
                let cancellation = cancellation.clone();
                tokio::task::spawn_blocking(move || data.read(&memory, &cancellation, |mut input| {
                    let first = read_page(&mut input.reader, 0, &memory)?;
                    let second = read_page(&mut input.reader, 1, &memory)?;
                    let crossing = read_page(&mut input.reader, 2, &memory)?;
                    let last = read_page(&mut input.reader, 3, &memory)?;
                    Ok((first, second, crossing, last))
                })).await.map_err(crate::invalid)??
            };
            let expected_retained = earlier_pages_retained + last_page_retained + occupied_bytes;
            assert_eq!(retained.used_bytes(), expected_retained);
            assert_eq!(first_read.as_record_batch(), &first);
            assert_eq!(second_read.as_record_batch(), &second);
            assert_eq!(crossing_read.as_record_batch(), &crossing);
            assert_eq!(last_read.as_record_batch(), &last);
            drop(first_read);
            assert_eq!(retained.used_bytes(), expected_retained);
            drop(second_read);
            assert_eq!(retained.used_bytes(), last_page_retained + occupied_bytes);
            drop(last_read);
            assert_eq!(retained.used_bytes(), occupied_bytes);
            drop((crossing_read, occupied));
            assert_eq!(memory.used_bytes(), 0);
        }
        cache.close_and_wait().await;
        Ok(())
    }

    #[tokio::test]
    async fn an_input_too_large_to_retain_is_read_through_a_store_that_keeps_its_scan_ranges_without_a_spill() -> Result<()> {
        let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::Utf8))]);
        let event = StoredEvent {
            position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("value".into(), Value::Utf8("x".repeat(3 << 20)))])),
        };
        let page = build_event_batch(&[event], Some(fields), None)?;
        let bytes = Bytes::from(rtdb_format::ipc::write_file(page.schema_ref(), std::slice::from_ref(&page))?);
        let key = ObjectKey::new("~objects/merge/data.arrow")?;
        let directory = tempfile::tempdir().unwrap();
        let cache = rtdb_read_tiers::DiskCache::open(directory.path().join("cache"), 64 << 20, MemoryBudget::new(64 << 20), rtdb_effects::system::monotonic()).unwrap();
        let store = disk_cached_unit(&cache, &key, bytes.clone()).await?;
        assert!(store.keeps_scan_ranges(&key));
        let memory = MemoryBudget::new(64 << 20);
        let retained = primary_data_budget(&memory);
        let cancellation = CancellationToken::new();
        let spill = spill_region(0);

        let data = PrimaryData::cached(&store, &key, None, &spill, bytes.len() as u64, &memory, &retained, &cancellation).await?;
        assert!(matches!(data, PrimaryData::Ranged(_)));
        let batch = {
            let memory = Arc::clone(&memory);
            let cancellation = cancellation.clone();
            tokio::task::spawn_blocking(move || {
                data.read(&memory, &cancellation, |mut input| read_page(&mut input.reader, 0, &memory))
            }).await.map_err(crate::invalid)??
        };
        let mut expected = ArrowFile::open(Arc::from(bytes.as_ref()), None)?;
        assert_eq!(batch.as_record_batch(), &expected.read_page(0)?);
        drop(batch);
        assert_eq!(memory.used_bytes(), 0);

        assert!(matches!(PrimaryData::cached(&store, &key, None, &spill, bytes.len() as u64, &memory, &memory.scope_with_limit(bytes.len()), &cancellation).await?,
            PrimaryData::Retained { .. }), "an input that fits the retained budget is still retained");
        cache.close_and_wait().await;
        Ok(())
    }

    #[tokio::test]
    async fn compaction_metadata_retains_original_bytes_up_to_the_job_limit() -> Result<()> {
        use rtdb_format::metadata::{LeafColumns, MetadataNode};

        let metadata = MetadataFile::from_nodes(vec![MetadataNode::Leaf {
            data_page_index: 3,
            columns: LeafColumns::new(Vec::new()),
        }], false)?;
        let bytes = Bytes::from(metadata.write()?);
        let size = bytes.len();
        let (store, key) = published_input(bytes.clone()).await?;
        let store: Arc<UnitStore> = store;
        let memory = MemoryBudget::new(8 << 20);
        let retained = memory.scope_with_limit(size);
        let cancellation = CancellationToken::new();
        let spill = spill_region(size as u64);
        let first = open_metadata(&store, &key, None, &spill, size as u64, &memory, &retained, &cancellation, None).await?;
        assert!(spill.check_capacity(size as u64).is_ok());
        assert_eq!(retained.used_bytes(), size);

        let second = open_metadata(&store, &key, None, &spill, size as u64, &memory, &retained, &cancellation, None).await?;
        assert!(spill.check_capacity(size as u64).is_ok());
        assert_eq!(retained.used_bytes(), size);

        let inputs = [first, second];
        let tasks = planner::plan(&inputs, &[])?;
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].pages.iter().map(|page| (page.segment, page.page)).collect::<Vec<_>>(), [(0, 3), (1, 3)]);
        drop(inputs);
        assert_eq!(retained.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn compaction_keeps_small_compressed_primary_and_metadata_inputs_without_a_spill() -> Result<()> {
        use arrow_array::RecordBatch;
        use arrow_ipc::{CompressionType, writer::{FileWriter, IpcWriteOptions}};
        use rtdb_format::metadata::{LeafColumns, MetadataNode};

        let event = StoredEvent {
            position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None, operation: StoredOperation::Delete,
        };
        let page = build_event_batch(&[event], None, None)?;
        let metadata = MetadataFile::from_nodes(vec![MetadataNode::Leaf {
            data_page_index: 0,
            columns: LeafColumns::new(Vec::new()),
        }], false)?;
        let mut reader = ArrowFile::open(metadata.write()?.into(), None)?;
        let metadata_page = reader.read_page(0)?;

        let memory = MemoryBudget::new(256 << 20);
        let cancellation = CancellationToken::new();
        for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
            let compress = |batch: &RecordBatch| -> Result<Bytes> {
                let options = IpcWriteOptions::default().try_with_compression(Some(codec)).map_err(crate::invalid)?;
                let mut writer = FileWriter::try_new_with_options(Vec::new(), batch.schema_ref(), options).map_err(crate::invalid)?;
                writer.write(batch).map_err(crate::invalid)?;
                let bytes = Bytes::from(writer.into_inner().map_err(crate::invalid)?);
                assert!(!rtdb_format::ipc::inspect_file(&mut Cursor::new(bytes.as_ref()))?.uncompressed);
                Ok(bytes)
            };
            let data = compress(&page)?;
            let data_len = data.len();
            let (data, key) = published_input(data).await?;
            let (metadata_store, metadata_key) = published_input(compress(&metadata_page)?).await?;
            let metadata_store: Arc<UnitStore> = metadata_store;
            let metadata_len = metadata_store.head(&metadata_key).await?.size as usize;
            let data_budget = memory.scope_with_limit(data_len);
            let metadata_budget = memory.scope_with_limit(metadata_len);
            let spill = spill_region(0);

            let input = PrimaryData::stored(data.as_ref(), &key, None, &spill, data_len as u64,
                &memory, &data_budget, &cancellation).await?;
            let mut primary = input.read(&memory, &cancellation, Ok)?;
            let batch = read_page(&mut primary.reader, 0, &memory)?;
            let metadata = open_metadata(&metadata_store, &metadata_key, None, &spill, metadata_len as u64,
                &memory, &metadata_budget, &cancellation, None).await?;
            let tasks = planner::plan(std::slice::from_ref(&metadata), &[])?;
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].pages[0].page, 0);
            assert_eq!(batch.as_record_batch(), &page);
            assert_eq!(data_budget.used_bytes(), data_len);
            drop((batch, primary, metadata));
            assert_eq!(memory.used_bytes(), 0);
        }
        Ok(())
    }

    fn page(events: &[StoredEvent]) -> Vec<PageEvent> { EventBatch::new(build_event_batch(events, None, None).unwrap()).unwrap().page_events().unwrap() }

    #[test]
    fn unique_ordered_l0_events_keep_their_original_intervals() {
        let event = |iid, lower, upper| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([iid; 16]),
            system_from: Timestamp(100),
            valid_time: Interval::from_micros(lower, upper).unwrap(),
            operation: StoredOperation::Delete,
            recency: None,
        };
        let mut input = page(&[event(1, 10, 20), event(2, 20, 30)]);
        assert!(!needs_same_time_resolution(&input));
        let (resolved, _charges) = resolve_same_time(&input, &MemoryBudget::new(1 << 20)).unwrap();
        assert_eq!(
            input.iter().map(EncodedEvent::header).collect::<Vec<_>>(),
            resolved.iter().map(EncodedEvent::header).collect::<Vec<_>>(),
        );
        input[1].iid = input[0].iid;
        assert!(needs_same_time_resolution(&input));
        input[1].iid = Iid([2; 16]);
        input[1].op = EventOp::Erase;
        assert!(needs_same_time_resolution(&input));
        input[1].op = EventOp::Delete;
        input[1].valid_time = Interval::from_micros(10, 10).unwrap();
        assert!(needs_same_time_resolution(&input));
        input[1].valid_time = Interval::ALL;
        input[1].system_from = Timestamp::MAX;
        assert!(needs_same_time_resolution(&input));
    }

    fn spill(schema: OutputSchema, memory: &Arc<MemoryBudget>) -> MergeOutput {
        let mut output = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
        output.start_spill(memory, &CancellationToken::new()).unwrap();
        output
    }

    fn spilled_pages(output: &MergeOutput) -> &SpilledFile {
        let MergePages::Spilled(file) = &output.pages else { panic!("expected spilled pages") };
        file
    }

    fn normalized_contents(output: layout::Normalized) -> (Arc<[u8]>, MetadataFile) {
        (output.data.read_all().unwrap().into(), MetadataFile::read_reader(output.metadata.open().unwrap()).unwrap())
    }

    fn decoded_compaction_pages(data: Arc<[u8]>) -> Vec<Vec<([u8; 32], Option<Timestamp>)>> {
        let mut reader = ArrowFile::open(data, None).unwrap();
        (0..reader.page_count()).map(|index| {
            let page = EventBatch::new(reader.read_page(index).unwrap()).unwrap();
            (0..page.len()).map(|index| {
                let event = page.read_event(index).unwrap();
                (event.retained_history_fingerprint().unwrap(), event.recency)
            }).collect()
        }).collect()
    }

    fn assert_decoded_metadata_eq(actual: &MetadataFile, expected: &MetadataFile) {
        use rtdb_format::metadata::MetadataNode;

        assert_eq!(actual.schema(), expected.schema());
        assert_eq!(actual.nodes().len(), expected.nodes().len());
        for (actual, expected) in actual.nodes().iter().zip(expected.nodes()) {
            match (actual, expected) {
                (MetadataNode::Leaf { data_page_index: actual_index, columns: actual_columns },
                    MetadataNode::Leaf { data_page_index: expected_index, columns: expected_columns }) => {
                    assert_eq!(actual_index, expected_index);
                    assert_eq!(serde_json::to_value(actual_columns.values().unwrap()).unwrap(),
                        serde_json::to_value(expected_columns.values().unwrap()).unwrap());
                }
                _ => assert_eq!(actual, expected),
            }
        }
    }

    #[test]
    fn retained_compaction_pages_match_spill_geometry_and_event_witnesses() {
        use rtdb_value::{time::{EventOrigin, EventPosition}, logical::TimeUnit, coord::Version, position::TxId};

        let memory = MemoryBudget::new(32 << 20);
        let config = MergeConfig { page_size: 3, ..Default::default() };
        let cancellation = CancellationToken::new();
        let fixed_width = [
            ("day", Value::DateDay(-2)),
            ("millis", Value::DateMilli(-1)),
            ("time", Value::Time { value: 100, unit: TimeUnit::Nanosecond, bit_width: 64 }),
            ("timestamp", Value::Timestamp { value: -1067, unit: TimeUnit::Nanosecond, timezone: Some("America/New_York".into()) }),
            ("duration", Value::Duration { value: -3, unit: TimeUnit::Microsecond }),
            ("uuid", Value::Uuid([0xab; 16])),
            ("fixed_binary", Value::FixedSizeBinary(vec![4, 5, 6])),
        ];
        let mut fields = StructFields::from([
            ("text".into(), LogicalType::Scalar(ScalarType::Utf8).maybe()),
            ("number".into(), LogicalType::Scalar(ScalarType::F64)),
        ]);
        for (name, value) in &fixed_width {
            fields.insert((*name).into(), value.logical_type());
        }
        let schema = OutputSchema {
            put: Some(Arc::new(fields)),
            iid_encoding: None, recency: false,
            include_origins: true, include_positions: true, redacted_leg: false,
        };
        let rows = [
            StoredOperation::Put(StructFields::from([("text".into(), Value::Utf8("a".into())), ("number".into(), Value::F64(-0.0))])),
            StoredOperation::Put(StructFields::from([("text".into(), Value::Null), ("number".into(), Value::F64(1.0))])),
            StoredOperation::Delete,
            StoredOperation::Delete,
            StoredOperation::Put(StructFields::from([("text".into(), Value::Utf8("b".into())), ("number".into(), Value::F64(2.0))])),
        ].into_iter().enumerate().map(|(row, mut operation)| {
            if let StoredOperation::Put(document) = &mut operation {
                for (name, value) in &fixed_width {
                    document.insert((*name).into(), value.clone());
                }
            }
            StoredEvent {
                iid: Iid([[0, 1, 16, 64, 65][row]; 16]), system_from: Timestamp(10 + row as i64),
                valid_time: Interval::from_micros(row as i64, 100).unwrap(),
                entity_key: None, commit_position: 0,
                origin: (row >= 2).then(|| EventOrigin::at([1; 16], row as u64, Version(1))),
                position: Some(EventPosition { transaction: TxId(1), ordinal: row as u64 }), recency: None, operation,
            }
        }).collect::<Vec<_>>();
        let input = EventBatch::new(build_event_batch(&rows, schema.put.as_deref().cloned(), None).unwrap()).unwrap();
        let events = input.page_events().unwrap();
        assert!(schema.supports_retention());
        for (tasks, lengths) in [
            (vec![(0..3, vec![0])], vec![3]),
            (vec![(0..2, vec![0, 0]), (2..3, vec![0, 1]), (3..5, vec![1])], vec![3, 2]),
        ] {
            let mut retained = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema.clone());
            let mut spilled = spill(schema.clone(), &memory);
            for output in [&mut retained, &mut spilled] {
                for (rows, path) in &tasks {
                    output.write(&events[rows.clone()], path.clone(), &config, &memory, &cancellation).unwrap();
                }
            }
            assert!(matches!(&retained.pages, MergePages::Retained(pages) if pages.batches.len() == tasks.len()));
            assert!(matches!(spilled.pages, MergePages::Writing(_)));

            let normalize = |output: MergeOutput| {
                let output = output.finish(&memory, &cancellation).unwrap();
                normalized_contents(output.normalize(&rtdb_value::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).unwrap())
            };
            let (retained_data, retained_meta) = normalize(retained);
            let (spilled_data, spilled_meta) = normalize(spilled);
            assert_eq!(decoded_compaction_pages(Arc::clone(&retained_data)), decoded_compaction_pages(spilled_data));
            assert_decoded_metadata_eq(&retained_meta, &spilled_meta);
            let mut reader = ArrowFile::open(retained_data, None).unwrap();
            assert_eq!(reader.page_count(), lengths.len());
            let mut offset = 0;
            for (index, length) in lengths.into_iter().enumerate() {
                let page = EventBatch::new(reader.read_page(index).unwrap()).unwrap();
                assert_eq!(page.len(), length);
                let observed = (0..length).map(|row| page.read_event(row).unwrap()).collect::<Vec<_>>();
                assert_eq!(observed.as_slice(), &rows[offset..offset + length]);
                offset += length;
            }
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn retained_historical_subtries_match_spill_with_iid_runs_and_recency_cells() {
        use arrow_array::{RunArray, types::Int32Type};
        use rtdb_format::metadata::MetadataNode;

        const SIX_HOURS: i64 = 6 * 3_600_000_000;
        let memory = MemoryBudget::new(32 << 20);
        let cancellation = CancellationToken::new();
        let date = CivilDate::from_ymd(1970, 1, 5).unwrap();
        let mut previous_layout = None;
        for recency in [false, true] {
            let config = MergeConfig { page_size: if recency { 4 } else { 8 }, ..Default::default() };
            let schema = OutputSchema {
                put: None, iid_encoding: Some(RunEndWidth::I32), recency,
                include_origins: false, include_positions: false, redacted_leg: false,
            };
            assert!(schema.supports_retention());
            let mut retained = MergeOutput::pending(spill_region(u64::MAX), Some(date), &[1], schema.clone());
            let mut spilled = MergeOutput::pending(spill_region(u64::MAX), Some(date), &[1], schema);
            spilled.start_spill(&memory, &cancellation).unwrap();
            for task in 0..16u8 {
                let path = vec![1, task / 4, task % 4];
                let iid = Iid([64 + (task << 2); 16]);
                let rows = [2, 1].map(|time| StoredEvent {
                    iid, system_from: Timestamp(time), valid_time: Interval::ALL,
                    entity_key: None, commit_position: 0, position: None, origin: None,
                    operation: StoredOperation::Delete,
                    recency: recency.then_some(Timestamp(if task % 2 == 0 { 0 } else { SIX_HOURS })),
                });
                let events = page(&rows);
                for output in [&mut retained, &mut spilled] {
                    output.write(&events, path.clone(), &config, &memory, &cancellation).unwrap();
                }
            }
            let normalize = |output: MergeOutput| {
                let output = output.finish(&memory, &cancellation).unwrap();
                normalized_contents(output.normalize(&rtdb_value::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).unwrap())
            };
            let (data, meta) = normalize(retained);
            let (spilled_data, spilled_meta) = normalize(spilled);
            let decoded = decoded_compaction_pages(Arc::clone(&data));
            assert_eq!(decoded, decoded_compaction_pages(spilled_data));
            assert_decoded_metadata_eq(&meta, &spilled_meta);

            let mut logical: Vec<_> = decoded.into_iter().flatten().map(|(witness, _)| witness).collect();
            logical.sort_unstable();
            if let Some(previous) = &previous_layout {
                assert_eq!(&logical, previous);
            }
            previous_layout = Some(logical);
            let Some(MetadataNode::IidBranch(root)) = meta.nodes().last() else { panic!("missing subtrie root") };
            assert_eq!(root.as_slice(), &[None, root[1], None, None]);
            let child = &meta.nodes()[root[1].unwrap()];
            if recency {
                let MetadataNode::RecencyBranch(cells) = child else { panic!("missing recency cells") };
                assert!(cells.iter().map(|(boundary, _)| *boundary).eq([Timestamp(0), Timestamp(SIX_HOURS)]));
            } else {
                assert!(matches!(child, MetadataNode::IidBranch(_)));
            }
            let mut data = ArrowFile::open(data, None).unwrap();
            assert_eq!(data.page_count(), if recency { 8 } else { 4 });
            for index in 0..data.page_count() {
                let batch = data.read_page(index).unwrap();
                let iids = batch.column_by_name("_iid").unwrap().as_any().downcast_ref::<RunArray<Int32Type>>().unwrap();
                let ends = if recency { &[2, 4][..] } else { &[2, 4, 6, 8][..] };
                assert_eq!(iids.run_ends().values(), ends);
            }
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn flat_compaction_pages_over_the_aggregate_retention_cap_spill_in_task_order() {
        let memory = MemoryBudget::new(64 << 20);
        let config = MergeConfig::default();
        let cancellation = CancellationToken::new();
        let schema = OutputSchema {
            put: Some(Arc::new(StructFields::from([("blob".into(), LogicalType::Scalar(ScalarType::Binary))]))),
            iid_encoding: None, recency: false,
            include_origins: false, include_positions: false, redacted_leg: false,
        };
        assert!(schema.supports_retention());
        for (count, bytes) in [(1, RETAINED_MERGE_BYTES + 1), (2, RETAINED_MERGE_BYTES / 2 + 1)] {
            let mut output = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema.clone());
            let events = (0..count).map(|index| StoredEvent {
                iid: Iid([64 * index as u8; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
                entity_key: None, commit_position: 0, origin: None, position: None, recency: None,
                operation: StoredOperation::Put(StructFields::from([("blob".into(), Value::Binary(vec![index as u8; bytes]))])),
            }).collect::<Vec<_>>();
            for (index, event) in events.iter().enumerate() {
                let input = EventBatch::new(build_event_batch(std::slice::from_ref(event), schema.put.as_deref().cloned(), None).unwrap()).unwrap();
                output.write(&input.page_events().unwrap(), vec![index as u8], &config, &memory, &cancellation).unwrap();
                assert_eq!(matches!(output.pages, MergePages::Writing(_)), index + 1 == count);
            }
            let output = output.finish(&memory, &cancellation).unwrap();
            assert_eq!(memory.used_bytes(), 0);
            let (mut reader, _reservation) = open_input(spilled_pages(&output).open().unwrap(), &memory).unwrap();
            assert_eq!(reader.page_count(), count);
            for (index, expected) in events.iter().enumerate() {
                let page = EventBatch::new(reader.read_page(index).unwrap()).unwrap();
                assert_eq!(page.len(), 1);
                assert_eq!(&page.read_event(0).unwrap(), expected);
            }
        }
    }

    #[test]
    fn retained_compaction_pages_obey_cancellation_and_temporary_byte_limit() {
        let memory = MemoryBudget::new(8 << 20);
        let config = MergeConfig { page_size: 1, ..Default::default() };
        let cancellation = CancellationToken::new();
        let schema = OutputSchema {
            put: None, iid_encoding: None, recency: false,
            include_origins: false, include_positions: false, redacted_leg: false,
        };
        let events = [0, 64].map(|bucket| StoredEvent {
            iid: Iid([bucket; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            entity_key: None, commit_position: 0, origin: None, position: None, recency: None,
            operation: StoredOperation::Delete,
        });
        let spill = spill_region(1);
        let staged = || {
            let mut output = MergeOutput::pending(spill.clone(), None, &[], schema.clone());
            for (index, event) in events.iter().enumerate() {
                output.write(&page(std::slice::from_ref(event)), vec![index as u8], &config, &memory, &cancellation).unwrap();
            }
            output.finish(&memory, &cancellation).unwrap()
        };

        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let error = staged().normalize(&rtdb_value::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancelled).err().unwrap();
        assert_eq!(error.code, crate::closed().code);
        let error = staged().normalize(&rtdb_value::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).err().unwrap();
        assert!(error.message.unwrap().contains("Spill byte limit exceeded"));
        assert!(spill.check_capacity(1).is_ok());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn normalization_shares_the_disk_limit_with_merge_spill_and_releases_partial_outputs() {
        let memory = MemoryBudget::new(8 << 20);
        let config = MergeConfig::default();
        let cancellation = CancellationToken::new();
        let schema = OutputSchema {
            put: None, iid_encoding: None, recency: false,
            include_origins: false, include_positions: false, redacted_leg: false,
        };
        let events = [StoredEvent {
            iid: Iid([1; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            entity_key: None, commit_position: 0, origin: None, position: None, recency: None,
            operation: StoredOperation::Delete,
        }];
        let staged = |spill| {
            let mut output = MergeOutput::pending(spill, None, &[], schema.clone());
            output.start_spill(&memory, &cancellation).unwrap();
            output.write(&page(&events), vec![], &config, &memory, &cancellation).unwrap();
            output.finish(&memory, &cancellation).unwrap()
        };
        let normalize = |output: MergeOutput| output.normalize(&rtdb_value::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation);

        let output = staged(spill_region(u64::MAX));
        let merge_bytes = std::fs::metadata(spilled_pages(&output).path()).unwrap().len();
        let normalized = normalize(output).unwrap();
        let data_bytes = std::fs::metadata(normalized.data.path()).unwrap().len();
        let expected = std::fs::read(normalized.metadata.path()).unwrap();

        let exact = merge_bytes + data_bytes + expected.len() as u64;
        let limited = spill_region(exact - 1);
        let error = normalize(staged(limited.clone())).err().unwrap();
        assert!(error.message.unwrap().contains("Spill byte limit exceeded"));
        assert!(limited.check_capacity(exact - 1).is_ok());

        let limited = spill_region(exact);
        let normalized = normalize(staged(limited.clone())).unwrap();
        assert_eq!(std::fs::read(normalized.metadata.path()).unwrap(), expected);
        assert!(limited.check_capacity(merge_bytes).is_ok());
        assert!(limited.check_capacity(merge_bytes + 1).is_err());
        drop(normalized);
        assert!(limited.check_capacity(exact).is_ok());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn normalization_reuses_a_spill_page_with_nullable_union_components() {
        use rtdb_value::{logical::{ListKind, ScalarType}, value::Value};

        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(32 << 20);
        let config = MergeConfig::default();
        let cancellation = CancellationToken::new();
        let values = [Value::FixedSizeList(vec![Value::F32(-0.0), Value::F64(f64::from_bits(0x7ff8_0000_0000_0042)), Value::Null].into()), Value::Null];
        let item = LogicalType::from_legs([LogicalType::Scalar(ScalarType::F32), LogicalType::Scalar(ScalarType::F64), LogicalType::Null]);
        let fields = Some(StructFields::from([("v".into(), LogicalType::List {
            kind: ListKind::FixedSizeList(3), element: Box::new(item),
        }.maybe())]));
        let events = values.into_iter().map(|value| StoredEvent { position: None,
            iid: Iid([1; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
            origin: None, commit_position: 0, entity_key: None, recency: None,
            operation: StoredOperation::Put(StructFields::from([("v".into(), value)])),
        }).collect::<Vec<_>>();
        let input = EventBatch::new(build_event_batch(&events, fields.clone(), None).unwrap()).unwrap();
        let schema = OutputSchema { put: fields.clone().map(Arc::new), iid_encoding: None, recency: false, include_origins: false, include_positions: false, redacted_leg: false };
        assert!(!schema.supports_retention());
        let mut spill = spill(schema, &memory);
        spill.write(&input.page_events().unwrap(), vec![], &config, &memory, &cancellation).unwrap();
        let spill = spill.finish(&memory, &cancellation).unwrap();

        let expected = rtdb_format::batch::copy_event_batch_with_recency(&events, fields.clone(), None, false).unwrap();
        let (mut reader, _reservation) = open_input(spilled_pages(&spill).open().unwrap(), &memory).unwrap();
        let decoded = read_page(&mut reader, 0, &memory).unwrap();
        assert_ne!(decoded.as_record_batch().schema(), expected.schema());
        let restored = rtdb_format::ipc::restore_spill_page_schema(decoded.as_record_batch(), expected.schema_ref()).unwrap().unwrap();
        let components = |batch: &arrow_array::RecordBatch| {
            use arrow_array::cast::AsArray;
            let op = batch.column_by_name("op").unwrap().as_union();
            let put = op.child(op.type_id(0)).as_struct();
            let values = put.column(0).as_fixed_size_list().values().as_union();
            values.child(values.type_id(0)).to_data().buffers()[0].as_ptr()
        };
        assert_eq!(components(decoded.as_record_batch()), components(&restored));
        let reference = directory.path().join("rebuilt.arrow");
        let mut writer = ArrowFileWriter::new(create_file(&reference).unwrap(), expected.schema_ref()).unwrap();
        writer.write_event_page(&expected, &memory).unwrap();
        writer.finish().unwrap();
        let mut metadata = rtdb_format::metadata::MetadataBuilder::new(false, true, rtdb_keys::memory::stats_seed()).sketching();
        metadata.write_leaf(&expected).unwrap();
        let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();

        let output = layout::normalize(&spill, &rtdb_value::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).unwrap();
        assert_eq!(decoded_compaction_pages(std::fs::read(output.data.path()).unwrap().into()),
            decoded_compaction_pages(std::fs::read(&reference).unwrap().into()));
        let reference_pages = rtdb_format::page_directory::PageDirectory::capture(&mut File::open(reference).unwrap(), &memory).unwrap();
        let reference_metadata = metadata.write_run_index(&reference_pages, Vec::new()).unwrap().0;
        let reference_metadata = MetadataFile::read(reference_metadata.into()).unwrap();
        let output_metadata = MetadataFile::read_reader(output.metadata.open().unwrap()).unwrap();
        assert_decoded_metadata_eq(&output_metadata, &reference_metadata);
    }

    #[test]
    fn normalization_splits_and_coalesces_spill_ranges_without_changing_events() {
        use rtdb_value::{logical::ScalarType, value::Value};

        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(32 << 20);
        let cancellation = CancellationToken::new();
        let fields = Some(StructFields::from([("v".into(), LogicalType::list(LogicalType::Scalar(ScalarType::F64).maybe()).maybe())]));
        let events = [0, 1, 128, 129].into_iter().map(|first| {
            let mut iid = [0; 16];
            iid[0] = first;
            StoredEvent {
                position: None,
                iid: Iid(iid), system_from: Timestamp(10), valid_time: Interval::ALL,
                origin: None, commit_position: 0, entity_key: None, recency: None,
                operation: if first == 1 { StoredOperation::Delete } else {
                    StoredOperation::Put(StructFields::from([("v".into(), Value::list(vec![
                        Value::F64(-0.0), Value::Null, Value::F64(f64::from_bits(0x7ff8_0000_0000_0042)),
                    ]))]))
                },
            }
        }).collect::<Vec<_>>();
        let output_schema = OutputSchema { put: fields.clone().map(Arc::new), iid_encoding: None, recency: false, include_origins: false, include_positions: false, redacted_leg: false };
        let schema = output_schema.schema().unwrap();
        for (name, page_size) in [("split", 2), ("coalesce", 4)] {
            let directory = directory.path().join(name);
            std::fs::create_dir(&directory).unwrap();
            let config = MergeConfig { page_size, ..Default::default() };
            let mut spill = spill(output_schema.clone(), &memory);
            let events_in = |events: &[StoredEvent]| {
                EventBatch::new(build_event_batch(events, fields.clone(), None).unwrap()).unwrap().page_events().unwrap()
            };
            if name == "split" {
                spill.write(&events_in(&events), vec![], &config, &memory, &cancellation).unwrap();
            } else {
                spill.write(&events_in(&events[..2]), vec![0], &config, &memory, &cancellation).unwrap();
                spill.write(&events_in(&events[2..]), vec![2], &config, &memory, &cancellation).unwrap();
            }
            let spill = spill.finish(&memory, &cancellation).unwrap();

            let (mut reader, _reservation) = open_input(spilled_pages(&spill).open().unwrap(), &memory).unwrap();
            let pages = (0..spill.leaves.len()).map(|page| {
                let decoded = read_page(&mut reader, page, &memory).unwrap();
                EventBatch::new(decoded.as_record_batch().clone()).unwrap()
            }).collect::<Vec<_>>();
            let ranges = if name == "split" { vec![(&pages[0], 2..4)] } else { vec![(&pages[0], 0..2), (&pages[1], 0..2)] };
            assert!(rtdb_format::batch::copy_spill_event_ranges(&ranges, &memory).unwrap().is_some());

            let reference = directory.join("rebuilt.arrow");
            let mut writer = ArrowFileWriter::new(create_file(&reference).unwrap(), &schema).unwrap();
            let mut metadata = rtdb_format::metadata::MetadataBuilder::new(false, true, rtdb_keys::memory::stats_seed()).sketching();
            let mut leaves = Vec::new();
            for events in events.chunks(page_size) {
                let batch = rtdb_format::batch::copy_event_batch_with_recency(events, fields.clone(), None, false).unwrap();
                leaves.push(metadata.write_leaf(&batch).unwrap());
                writer.write_event_page(&batch, &memory).unwrap();
            }
            if name == "split" { metadata.write_iid_branch([Some(leaves[0]), None, Some(leaves[1]), None]).unwrap(); }
            let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
            writer.finish().unwrap();

            let output = layout::normalize(&spill, &rtdb_value::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).unwrap();
            assert_eq!(decoded_compaction_pages(std::fs::read(output.data.path()).unwrap().into()),
                decoded_compaction_pages(std::fs::read(&reference).unwrap().into()));
            let reference_pages = rtdb_format::page_directory::PageDirectory::capture(&mut File::open(reference).unwrap(), &memory).unwrap();
            let reference_metadata = metadata.write_run_index(&reference_pages, Vec::new()).unwrap().0;
            let reference_metadata = MetadataFile::read(reference_metadata.into()).unwrap();
            let output_metadata = MetadataFile::read_reader(output.metadata.open().unwrap()).unwrap();
            assert_decoded_metadata_eq(&output_metadata, &reference_metadata);
        }
        assert_eq!(memory.used_bytes(), 0);
    }




    #[test]
    fn compaction_retains_the_ordered_prefix_at_a_tied_sql_time() {
        use rtdb_value::{time::EventPosition, logical::{LogicalType, ScalarType}, position::TxId, value::Value};
        let memory = MemoryBudget::new(1 << 20);
        let events = [12, 11].map(|transaction| StoredEvent {
            position: Some(EventPosition { transaction: TxId(transaction), ordinal: 0 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([1; 16]),
            system_from: Timestamp(100),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(transaction))])),
            recency: None,
        });
        let fields = StructFields::from([("value".into(), LogicalType::Scalar(rtdb_value::logical::ScalarType::I64))]);
        let input = EventBatch::new(build_event_batch(&events, Some(fields), None).unwrap()).unwrap();
        let (surviving, _charges) = resolve_same_time(&input.page_events().unwrap(), &memory).unwrap();
        assert_eq!(surviving.iter().map(EncodedEvent::header).collect::<Vec<_>>(), events.map(|event| event.header()));
    }

    #[test]
    fn same_time_compaction_keeps_temporal_state_separate_for_colliding_keys() {
        let memory = MemoryBudget::new(1 << 20);
        let events = [b"world-a".as_slice(), b"world-b".as_slice()].map(|key| StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: Some(Arc::from(key)), iid: Iid([1; 16]), system_from: Timestamp(100),
            valid_time: Interval::ALL, operation: StoredOperation::Delete, recency: None,
        });
        let input = page(&events);
        let (rows, charges) = resolve_same_time(&input, &memory).unwrap();
        assert_eq!(rows.iter().map(PageEvent::entity_key).collect::<Vec<_>>(), [Some(b"world-a".as_slice()), Some(b"world-b".as_slice())]);
        drop((rows, charges));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn compaction_reserves_encoding_scratch_before_writing_a_page() {
        let fields = StructFields::from([("payload".into(), LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary))]);
        let input = build_event_batch(&[StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([1; 16]), system_from: Timestamp(100), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("payload".into(), rtdb_value::value::Value::Binary(vec![7; 1 << 20]))])),
        }], Some(fields), None).unwrap();
        let file = tempfile::tempfile().unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let mut writer = ArrowFileWriter::new_reserved(file, input.schema_ref(), &memory).unwrap();
        let position = writer.bytes_written();
        let before = memory.used_bytes();

        let error = writer.write_event_page(&input, &memory).unwrap_err();

        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(writer.bytes_written(), position);
        assert_eq!(memory.used_bytes(), before);
    }

    fn merge_event_headers<R>(
        streams: &[Vec<rtdb_format::trie::EventRow<R>>],
    ) -> Option<Vec<&rtdb_format::trie::EventRow<R>>> {
        let key = |(stream, row): row_heap::Head| {
            crate::compact::key::row_key(streams[stream][row].header, stream, row, stream)
        };
        let mut heads = row_heap::from_pages(streams.len(), |stream| streams[stream].len(), key)?;
        let mut events = Vec::new();
        while let Some(&(stream, _)) = heads.first() {
            let (page, row) = row_heap::take_minimum(&mut heads, streams[stream].len(), key);
            events.push(&streams[page][row]);
        }
        Some(events)
    }

    #[test]
    fn compaction_heap_retains_equal_time_stream_precedence() {
        let event = |entity, system, source| rtdb_format::trie::EventRow {
            header: rtdb_value::time::EventHeader {
                position: None,
                commit_position: 0,
                iid: Iid([entity; 16]),
                system_from: Timestamp(system),
                valid_time: Interval::ALL,
                op: EventOp::Put,
            },
            source,
        };
        let first = vec![
            event(1, 3, "a3"),
            event(1, 2, "a2-first"),
            event(2, 9, "b9"),
        ];
        let second = vec![
            event(1, 2, "a2-second"),
            event(1, 1, "a1"),
            event(3, 1, "c1"),
        ];
        let streams = [first, second];
        let merged = merge_event_headers(&streams).unwrap();
        assert_eq!(
            merged.iter().map(|row| row.source).collect::<Vec<_>>(),
            ["a3", "a2-first", "a2-second", "a1", "b9", "c1"]
        );
        assert!(merge_event_headers(&[vec![event(1, 1, "older"), event(1, 2, "newer")]]).is_none());
    }

    #[test]
    fn compaction_heap_keeps_put_after_same_transaction_erase() {
        use rtdb_fold_persisted::PartitionState;
        use rtdb_format::event::StoredOperation;
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_fold_core::temporal::HistoryResolver;
        use rtdb_value::{id::EntityId, time::TemporalBounds, position::{TransactionKey, TxId}, value::Value};

        let table = TableRef::new("public", "docs");
        let document = |value| {
            StructFields::from([
                ("_id".into(), Value::I64(1)),
                ("v".into(), Value::I64(value)),
            ])
        };
        let state = PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let budget = MemoryBudget::new(1 << 24);
        let key = TransactionKey {
            tx_id: TxId(0),
            system_time: Timestamp(100),
        };
        let mut tx =
            TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key, budget).unwrap();
        tx.put(table.clone(), document(10), Interval::ALL).unwrap();
        tx.delete(table.clone(), &EntityId::Integer(1), Interval::ALL)
            .unwrap();
        tx.put(table.clone(), document(20), Interval::ALL).unwrap();
        tx.erase(table.clone(), &EntityId::Integer(1)).unwrap();
        tx.put(table.clone(), document(30), Interval::ALL).unwrap();
        let snapshot = tx.snapshot().unwrap();
        let streams: Vec<_> = snapshot
            .segments(&table)
            .iter()
            .map(|segment| segment.ordered_events().unwrap())
            .collect();
        let mut resolver = HistoryResolver::new(TemporalBounds::default(), false);
        let mut documents = Vec::new();
        for event in merge_event_headers(&streams).unwrap() {
            for row in resolver
                .resolve(&event.header, event.source.clone())
                .unwrap()
            {
                if let StoredOperation::Put(document) = row.source.event().unwrap().operation {
                    documents.push(document);
                }
            }
        }
        assert_eq!(documents, vec![document(30)]);
    }

    #[test]
    fn row_heap_matches_flatten_and_sort_without_losing_occurrences() {
        use std::cmp::Reverse;

        let iids = [
            Iid([0, 255, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255]),
            Iid([128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
        ];
        let events: Vec<_> = iids.into_iter().flat_map(|iid| {
            [i64::MAX - 1, i64::MIN + 1].map(|system_from| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
                iid,
                system_from: Timestamp(system_from),
                valid_time: Interval::from_micros(10, 20).unwrap(),
                operation: StoredOperation::Delete,
                recency: None,
            })
        }).collect();

        let mut pages = vec![Vec::new()];
        for (index, event) in events.iter().enumerate() {
            pages.push(page(std::slice::from_ref(event)));
            for later in &events[index..] {
                pages.push(page(&[event.clone(), later.clone()]));
            }
        }

        let key = |event: &PageEvent| (event.iid, Reverse(event.system_from));
        for count in 0..=4 {
            for mut choice in 0..pages.len().pow(count) {
                let streams: Vec<_> = (0..count).map(|source_precedence| {
                    let events = pages[choice % pages.len()].clone();
                    choice /= pages.len();
                    planner::PageRows { source_precedence: source_precedence as usize, events }
                }).collect();
                let lengths: Vec<_> = streams.iter().map(|page| page.events.len()).collect();
                let mut expected: Vec<_> = streams.iter().flat_map(|page| page.events.iter()).map(key).collect();
                expected.sort();

                let mut heap = planner::RowHeap::new(&streams).unwrap();
                let mut positions = vec![0; streams.len()];
                let mut observed = Vec::with_capacity(expected.len());
                while let Some((stream, row)) = heap.next() {
                    assert_eq!(row, positions[stream], "merge skipped or repeated a row in a stream");
                    positions[stream] += 1;
                    observed.push(key(&streams[stream].events[row]));
                }
                assert_eq!(positions, lengths, "merge did not consume every input occurrence");
                assert_eq!(observed, expected, "merge order differs from sorting the input");
            }
        }

        for [later, earlier] in [[&events[1], &events[0]], [&events[2], &events[0]]] {
            let unsorted = [planner::PageRows { source_precedence: 0, events: page(&[later.clone(), earlier.clone()]) }];
            let error = planner::RowHeap::new(&unsorted).err().unwrap();
            assert_eq!(error.message.as_deref(), Some("Compaction page is not IID ascending and system-position descending"));
        }
    }

    #[test]
    fn same_time_compaction_preserves_the_winning_put_or_delete_at_each_valid_time() {
        use rtdb_value::{logical::ScalarType, value::Value};

        let intervals = [(0, 1), (0, 2), (0, 3), (1, 1), (1, 2), (1, 3), (2, 3)];
        let choices = intervals.len() * 2;
        let ordinal_type = LogicalType::Scalar(ScalarType::I64);
        let fields = StructFields::from([("ordinal".into(), ordinal_type.clone())]);
        let contains = |span: Interval, time: i64| span.lower().0 <= time && time < span.upper().0;
        let memory = MemoryBudget::new(1 << 20);

        for count in 0..=3 {
            for mut choice in 0..choices.pow(count) {
                let commands: Vec<_> = (0..count).map(|ordinal| {
                    let selected = choice % choices;
                    choice /= choices;
                    let (lower, upper) = intervals[selected / 2];
                    let operation = if selected % 2 == 0 {
                        StoredOperation::Put(StructFields::from([("ordinal".into(), Value::I64(i64::from(ordinal)))]))
                    } else { StoredOperation::Delete };
                    StoredEvent { position: None,
                        origin: None,
                        commit_position: 0,
                        entity_key: None,
                        iid: Iid([1; 16]),
                        system_from: Timestamp(100),
                        valid_time: Interval::from_micros(lower, upper).unwrap(),
                        operation,
                        recency: None,
                    }
                }).collect();
                let input = build_event_batch(&commands, Some(fields.clone()), None).unwrap();
                let input = EventBatch::new(input).unwrap().page_events().unwrap();
                let (resolved, charges) = resolve_same_time(&input, &memory).unwrap();

                for instant in -1..=4 {
                    let expected = commands.iter().find(|row| contains(row.valid_time, instant)).map(|row| match &row.operation {
                        StoredOperation::Put(document) => Some(document.get("ordinal").unwrap().clone()),
                        StoredOperation::Delete => None,
                        StoredOperation::Erase | StoredOperation::Redacted => unreachable!(),
                    });
                    let mut covering = resolved.iter().filter(|row| contains(row.valid_time, instant));
                    let observed = covering.next().map(|row| match row.op {
                        EventOp::Put => Some(row.put_cell("ordinal", &ordinal_type).unwrap().into_owned()),
                        EventOp::Delete => None,
                        EventOp::Erase | EventOp::Redacted => unreachable!(),
                    });
                    assert!(covering.next().is_none(), "resolved same-time fragments overlap at {instant}");
                    assert_eq!(observed, expected, "same-time resolution changed the winning command at {instant}");
                }

                drop((resolved, charges));
                assert_eq!(memory.used_bytes(), 0);
            }
        }
    }

    #[test]
    fn same_time_compaction_resolves_a_lone_event_with_only_its_output_row() {
        let input = page(&[StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([1; 16]),
            system_from: Timestamp(100),
            valid_time: Interval::from_micros(10, 20).unwrap(),
            operation: StoredOperation::Delete,
            recency: None,
        }]);
        let output = row_bytes(&input[0]).unwrap() * 2;
        let memory = MemoryBudget::new(output - 1);
        let error = resolve_same_time(&input, &memory).err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(memory.used_bytes(), 0);

        let memory = MemoryBudget::new(output);
        let (rows, charges) = resolve_same_time(&input, &memory).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].header(), input[0].header());
        assert_eq!(memory.used_bytes(), output);
        drop((rows, charges));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn same_time_compaction_admits_the_ceiling_before_cloning_a_second_events_row() {
        let event = |lower, upper| StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([1; 16]),
            system_from: Timestamp(100),
            valid_time: Interval::from_micros(lower, upper).unwrap(),
            operation: StoredOperation::Delete,
            recency: None,
        };
        let input = page(&[event(10, 20), event(30, 40)]);
        let ceiling = 7 * std::mem::size_of::<Timestamp>() + 256;
        let output = row_bytes(&input[0]).unwrap() * 2;
        let limit = output + ceiling - 1;
        let memory = MemoryBudget::new(limit);
        let error = resolve_same_time(&input, &memory).err().unwrap();
        let expected = format!("Cannot reserve {ceiling} bytes from budget {limit} with {output} retained");
        assert_eq!(error.message.as_deref(), Some(expected.as_str()));
        assert_eq!(memory.used_bytes(), 0);
    }
}
