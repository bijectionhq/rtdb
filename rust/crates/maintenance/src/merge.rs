#[path = "allocation.rs"]
pub(crate) mod allocation;
#[path = "compact/mod.rs"]
mod compact;
#[path = "key_tables.rs"]
mod key_tables;

use rtdb_format::{PublishRecord, run_index::RunIndexRef};
mod layout;
mod planner;
mod row_heap;

use rtdb_types::StructFields;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use async_trait::async_trait;
use arrow_schema::{DataType, SchemaRef};
use bytes::Bytes;
use rtdb_types::CivilDate;
use rtdb_columnar::{MemoryBudget, MemoryReservation, OwnedBatch, from_field};
use rtdb_format::{data::{EncodedEvent, EventBatch, PageEvent, compacted_event_schema, copy_compaction_batch}, ipc::{ArrowFile, ArrowFileWriter, inspect_file_reserved}, keys::TrieKey,
    log::proto, metadata::MetadataFile};
use rtdb_index::PartitionValue;
use rtdb_storage::{ExpectedObject, HeldView, IoRegion, LocalFile, ObjectKey, ObjectStore, ReadReservation, RetainedBytes};
use rtdb_temporal::AdmittedPolygonCalculator;
use rtdb_types::{AnomalyKind, EventOp, Iid, Interval, LogicalType, Result, RunEndWidth, ScalarType, StorageEpoch, StorageVersion, TableRef, Timestamp};
use tokio_util::sync::CancellationToken;
use crate::{CompactionExecutor, CompactionJob, RecencyMode, SnapshotSource};
use compact::horizon_step::system_cell_closed;
use compact::key::same_time_key;
pub use compact::route::{RecencyPartition, recency_partition};
use compact::step::{EntityStates, SameTimeState, needs_same_time_resolution};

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
    store: Arc<dyn ObjectStore>,
    snapshots: Arc<dyn SnapshotSource>,
    memory: Arc<MemoryBudget>,
    version: StorageVersion,
    epoch: StorageEpoch,
    config: MergeConfig,
}

impl SegmentCompactor {
    pub fn new(store: Arc<dyn ObjectStore>, snapshots: Arc<dyn SnapshotSource>, memory: Arc<MemoryBudget>,
        version: StorageVersion, epoch: StorageEpoch, config: MergeConfig) -> Result<Self> {
        if config.page_size == 0 || config.temporary_byte_limit == 0 { return Err(crate::invalid("Compaction page size and temporary byte limit must be positive")); }
        Ok(Self { store, snapshots, memory, version, epoch, config })
    }
}

/// One input as the merge reads it; `cap` is the fork cap of a fork ancestor's file, [`crate::CompactionInput::cap`].
struct InputSegment { key: TrieKey, data: PrimaryReader, cap: Option<Timestamp> }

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

struct MergeOutput {
    path: PathBuf,
    part: Vec<u8>,
    recency: Option<CivilDate>,
    schema: OutputSchema,
    pages: MergePages,
    leaves: Vec<layout::Leaf>,
}

enum MergePages {
    Retained(RetainedPages),
    Writing(ArrowFileWriter),
    Spilled,
}

#[derive(Default)]
struct RetainedPages {
    batches: Vec<OwnedBatch>,
    bytes: usize,
}

struct MergePlan {
    tasks: Vec<planner::Task>,
    source_precedence: Vec<usize>,
}

const RETAINED_MERGE_BYTES: usize = 2 * 1024 * 1024;
const RETAINED_MERGE_TASKS: usize = 16;

#[derive(Clone)]
struct OutputSchema { put: Option<Arc<StructFields<LogicalType>>>, iid_encoding: Option<RunEndWidth>, recency: bool, keyed: bool, topology: bool, include_origins: bool, include_positions: bool, redacted_leg: bool }

impl OutputSchema {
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

    fn batch<E: EncodedEvent>(&self, events: &[E], memory: &Arc<MemoryBudget>) -> Result<OwnedBatch> {
        let batch = copy_compaction_batch(events, self.put.as_deref().cloned(), self.iid_encoding, self.recency, self.redacted_leg, memory)?;
        let batch = if self.topology {
            rtdb_format::data::with_topology_commit_positions(batch, memory)?
        } else {
            batch
        };
        if self.include_origins && batch.batch().column_by_name(rtdb_format::data::EVENT_ORIGIN_FIELD).is_none() {
            return rtdb_format::data::append_origins(&batch, std::iter::repeat_n(None, events.len()), memory);
        }
        Ok(batch)
    }
    fn schema(&self) -> Result<SchemaRef> {
        let schema = compacted_event_schema(self.put.as_deref().cloned(), self.iid_encoding, self.recency, self.redacted_leg)?;
        let mut fields = schema.fields().to_vec();
        if self.keyed {
            fields.push(Arc::new(rtdb_format::data::entity_key_field()));
        }
        if self.keyed || self.topology {
            fields.push(Arc::new(rtdb_format::data::commit_position_field()));
        }
        if self.include_origins { fields.push(Arc::new(rtdb_format::data::event_origin_field())); }
        if self.include_positions { fields.push(Arc::new(rtdb_format::data::event_position_field())); }
        Ok(Arc::new(arrow_schema::Schema::new(fields)))
    }
}

fn create_file(path: &Path) -> Result<File> {
    OpenOptions::new().create_new(true).write(true).read(true).open(path).map_err(crate::invalid)
}

fn remove_temporary_file(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(crate::invalid(error)),
    }
}

/// What encoding an event may hold at once: its document's decoded cells, and the event itself.
fn row_bytes(event: &PageEvent) -> Result<usize> {
    event.document_bytes()?.checked_add(event.entity_key().map_or(0, |key| key.len()))
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<PageEvent>() + 128)).ok_or_else(|| crate::invalid("Compaction row size overflow"))
}

fn event_reservation(memory: &Arc<MemoryBudget>, events: &[PageEvent], multiplier: usize) -> Result<Arc<MemoryReservation>> {
    let size = events.iter().try_fold(65_536usize, |size, event| size.checked_add(row_bytes(event)?).ok_or_else(|| crate::invalid("Compaction row size overflow")))?;
    memory.reserve(size.checked_mul(multiplier).ok_or_else(|| crate::invalid("Compaction allocation bound overflow"))?)
}

fn disk_usage(directory: &Path) -> Result<u64> {
    std::fs::read_dir(directory).map_err(crate::invalid)?.try_fold(0u64, |total, entry| {
        let size = entry.map_err(crate::invalid)?.metadata().map_err(crate::invalid)?.len();
        total.checked_add(size).ok_or_else(|| crate::invalid("Temporary file size overflow"))
    })
}

fn check_disk(directory: &Path, limit: u64, additional: u64) -> Result<()> {
    if limit == u64::MAX { return Ok(()); }
    if disk_usage(directory)?.checked_add(additional).is_none_or(|size| size > limit) { return Err(crate::invalid("Compaction temporary disk budget exceeded")); }
    Ok(())
}

fn disk_remaining(directory: &Path, limit: u64) -> Result<u64> {
    if limit == u64::MAX { return Ok(limit); }
    limit.checked_sub(disk_usage(directory)?).ok_or_else(|| crate::invalid("Compaction temporary disk budget exceeded"))
}

fn limit_writer(writer: &mut ArrowFileWriter, directory: &Path, limit: u64) -> Result<()> {
    if limit == u64::MAX { return Ok(()); }
    let allowance = writer.bytes_written().checked_add(disk_remaining(directory, limit)?).ok_or_else(|| crate::invalid("Compaction temporary disk budget overflow"))?;
    writer.set_byte_limit(allowance)
}

pub async fn download(store: &dyn ObjectStore, memory: &Arc<MemoryBudget>, key: &ObjectKey, path: &Path, cancellation: &CancellationToken) -> Result<File> {
    download_sized(store, memory, key, path, store.head(key).await?.size, cancellation).await
}

fn reserve_input_read(
    store: &dyn ObjectStore, key: &ObjectKey, count: usize, ranges: bool,
    retained_memory: &Arc<MemoryBudget>, memory: &Arc<MemoryBudget>,
) -> Result<ReadReservation> {
    let allocation = if ranges { store.scan_range_allocation(key, count)? } else { store.whole_object_allocation(key, count)? };
    let retained = retained_memory.reserve(allocation.retained_bytes.max(count))?;
    let scratch = (allocation.scratch_bytes > 0).then(|| memory.reserve(allocation.scratch_bytes)).transpose()?;
    Ok(ReadReservation::funded(count, retained, scratch))
}

/// Funds a retained read if both budgets have room for it, so the caller can take the download path instead.
fn try_reserve_input_read(
    store: &dyn ObjectStore, key: &ObjectKey, count: usize, ranges: bool,
    retained_memory: &Arc<MemoryBudget>, memory: &Arc<MemoryBudget>,
) -> Result<Option<ReadReservation>> {
    let allocation = if ranges { store.scan_range_allocation(key, count)? } else { store.whole_object_allocation(key, count)? };
    let Some(retained) = retained_memory.try_reserve(allocation.retained_bytes.max(count)) else { return Ok(None) };
    let scratch = match allocation.scratch_bytes {
        0 => None,
        bytes => match memory.try_reserve(bytes) { Some(scratch) => Some(scratch), None => return Ok(None) },
    };
    Ok(Some(ReadReservation::funded(count, retained, scratch)))
}

/// Reads `reservation.length()` bytes of `key` from `position`. A read of the whole object that names `sealed`, what
/// its catalog entry records of its stored bytes, is verified before it is opened, so it may be served by a zone peer.
async fn read_input_bytes(
    store: &dyn ObjectStore, key: &ObjectKey, position: u64, ranges: bool,
    reservation: ReadReservation, sealed: Option<&ExpectedObject>, cancellation: &CancellationToken,
) -> Result<RetainedBytes> {
    if cancellation.is_cancelled() { return Err(crate::closed()); }
    let bytes = if let Some(expected) = sealed.filter(|_| position == 0) {
        reservation.finish(store.get_expecting_sealed(key, expected).await?)?
    } else if ranges {
        store.get_reserved_scan_range(key, position..position + reservation.length() as u64, reservation).await?
    } else {
        store.get_reserved_object(key, reservation).await?
    };
    if cancellation.is_cancelled() { return Err(crate::closed()); }
    Ok(bytes)
}

async fn download_sized(
    store: &dyn ObjectStore, memory: &Arc<MemoryBudget>, key: &ObjectKey, path: &Path,
    size: u64, cancellation: &CancellationToken,
) -> Result<File> {
    if cancellation.is_cancelled() { return Err(crate::closed()); }
    let mut file = create_file(path)?;
    let ranges = store.supports_scan_ranges(key);
    let mut position = 0;
    while position < size {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let remaining = size - position;
        let count = usize::try_from(if ranges { remaining.min(1024 * 1024) } else { remaining }).map_err(crate::invalid)?;
        let reservation = reserve_input_read(store, key, count, ranges, memory, memory)?;
        let bytes = read_input_bytes(store, key, position, ranges, reservation, None, cancellation).await?;
        file.write_all(bytes.as_slice()).map_err(crate::invalid)?;
        position += count as u64;
    }
    file.seek(SeekFrom::Start(0)).map_err(crate::invalid)?;
    Ok(file)
}

fn if_memory_available<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.is(AnomalyKind::ResourceExhausted) => Ok(None),
        Err(error) => Err(error),
    }
}

async fn open_metadata(
    shared: &Arc<dyn ObjectStore>, key: &ObjectKey, sealed: Option<&ExpectedObject>, path: &Path, size: u64,
    memory: &Arc<MemoryBudget>, retained_memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    publication: Option<(RunIndexRef, u64)>,
) -> Result<InputMetadata> {
    if cancellation.is_cancelled() { return Err(crate::closed()); }
    let store = shared.as_ref();
    let ranges = store.supports_scan_ranges(key);
    let (mut file, inspected) = if let Ok(count) = usize::try_from(size)
        && count > 0 && count <= retained_memory.limit_bytes()
        && let Some(reservation) = try_reserve_input_read(store, key, count, ranges, retained_memory, memory)?
    {
        let bytes = read_input_bytes(store, key, 0, ranges, reservation, sealed, cancellation).await?;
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
        let mut file = create_file(path)?;
        file.write_all(bytes.as_slice()).map_err(crate::invalid)?;
        (file, inspected)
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
        (download_sized(store, memory, key, path, size, cancellation).await?, None)
    };
    if cancellation.is_cancelled() { return Err(crate::closed()); }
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

fn open_local_metadata(local: LocalFile, memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>,
    publication: Option<(RunIndexRef, u64)>,
) -> Result<InputMetadata> {
    let mut file = local.into_reader();
    if publication.is_some() || MetadataFile::has_point_prefix(&mut file)? {
        return open_run_metadata(file, memory, publication);
    }
    let layout = inspect_file_reserved(&mut file, |bytes| memory.reserve(bytes))?;
    let reservation = memory.reserve(layout.full_allocation_bound()?)?;
    let file = open_local_arrow(file, layout, retained)?;
    Ok(InputMetadata { file: MetadataFile::read_file(file)?, _reservation: reservation })
}

fn open_local_arrow(
    file: rtdb_storage::LocalFileReader, layout: rtdb_format::ipc::FileLayout, retained: &Arc<MemoryBudget>,
) -> Result<ArrowFile> {
    if !layout.uncompressed || retained.limit_bytes() == 0 { return ArrowFile::from_inspected_reader(file, None, layout); }
    let retained = Arc::clone(retained);
    // SAFETY: inspection and every mapped view use the same open immutable object.
    unsafe {
        ArrowFile::from_inspected_reader_with_retained_ranges(file, None, layout, move |file, range| {
            let length = usize::try_from(range.end - range.start).map_err(crate::invalid)?;
            let Some(charge) = retained.try_reserve(length) else { return Ok(None); };
            let reservation = ReadReservation::funded(length, charge, None);
            Ok(file.map_reserved_range(range, reservation).ok().map(|bytes| Bytes::from_owner(InputBytes(bytes))))
        })
    }
}

pub fn open_input(
    mut file: impl Read + Seek + Send + 'static,
    memory: &Arc<MemoryBudget>,
) -> Result<(ArrowFile, Arc<MemoryReservation>)> {
    let layout = inspect_file_reserved(&mut file, |bytes| memory.reserve(bytes))?;
    let reservation = memory.reserve(layout.opening_allocation_bound()?)?;
    let reader = ArrowFile::from_inspected_reader(file, None, layout)?;
    Ok((reader, reservation))
}

pub(crate) struct PrimaryReader {
    pub(crate) reader: ArrowFile,
    _opening: Arc<MemoryReservation>,
}

pub(crate) enum PrimaryData {
    File(File),
    Local { file: LocalFile, retained: Arc<MemoryBudget> },
    Retained { bytes: Bytes, spill: PathBuf },
    Ranged(RangedInput),
}

/// The bytes a ranged input reads in one request, matching the disk cache's default extent.
const INPUT_WINDOW_BYTES: u64 = 1024 * 1024;

/// An object read in aligned windows from a store that keeps its scan ranges, so that the store's cache is the input's spill.
/// Holds a reusable read reservation, with separate funding for a window held by a decoded page.
/// Windows are fetched synchronously on the segment compactor's blocking worker.
pub(crate) struct RangedInput {
    store: Arc<dyn ObjectStore>,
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
        store: &Arc<dyn ObjectStore>, key: &ObjectKey, size: u64, memory: &Arc<MemoryBudget>,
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
            let bytes = futures::executor::block_on(read_input_bytes(self.store.as_ref(), &self.key, start, true, reservation, None, &self.cancellation))?;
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

/// Whether reading `key` of `size` bytes may write a temporary file: always, unless `store` keeps its scan ranges and the input is too large to retain.
fn spills_input(store: &dyn ObjectStore, key: &ObjectKey, size: u64, retained: &Arc<MemoryBudget>) -> bool {
    !store.keeps_scan_ranges(key) || size <= retained.limit_bytes() as u64
}

pub(crate) fn primary_data_budget(memory: &Arc<MemoryBudget>) -> Arc<MemoryBudget> {
    const RETAINED_PRIMARY_BYTES: usize = 1024 * 1024;
    memory.scope_with_limit(RETAINED_PRIMARY_BYTES.min(memory.limit_bytes() / 8))
}

impl PrimaryData {
    pub(crate) async fn stored(
        store: &dyn ObjectStore, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: PathBuf, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Self> {
        if let Some(input) = Self::retained(store, key, sealed, &spill, size, memory, retained, cancellation).await? { return Ok(input); }
        Ok(Self::File(download_sized(store, memory, key, &spill, size, cancellation).await?))
    }

    /// Like `stored`, but an input too large to retain is read in windows where `store` keeps its scan ranges, rather than downloaded to `spill`.
    pub(crate) async fn cached(
        store: &Arc<dyn ObjectStore>, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: PathBuf, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Self> {
        if let Some(input) = Self::retained(store.as_ref(), key, sealed, &spill, size, memory, retained, cancellation).await? { return Ok(input); }
        if store.keeps_scan_ranges(key) { return Ok(Self::Ranged(RangedInput::new(store, key, size, memory, retained, cancellation)?)); }
        Ok(Self::File(download_sized(store.as_ref(), memory, key, &spill, size, cancellation).await?))
    }

    async fn retained(
        store: &dyn ObjectStore, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Path, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        if let Ok(count) = usize::try_from(size)
            && count > 0 && count <= retained.limit_bytes()
        {
            let ranges = store.supports_scan_ranges(key);
            if let Some(reservation) = try_reserve_input_read(store, key, count, ranges, retained, memory)? {
                let bytes = read_input_bytes(store, key, 0, ranges, reservation, sealed, cancellation).await?;
                return Ok(Some(Self::Retained { bytes: Bytes::from_owner(InputBytes(bytes)), spill: spill.to_owned() }));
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
            Self::File(file) => file,
            Self::Local { file: local, retained } => {
                let mut file = local.into_reader();
                let layout = inspect_file_reserved(&mut file, |bytes| memory.reserve(bytes))?;
                let opening = memory.reserve(layout.opening_allocation_bound()?)?;
                let reader = open_local_arrow(file, layout, &retained)?;
                return consume(PrimaryReader { reader, _opening: opening });
            }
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
                let mut file = create_file(&spill)?;
                file.write_all(&bytes).map_err(crate::invalid)?;
                file
            }
        };
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let (reader, opening) = open_input(file, memory)?;
        consume(PrimaryReader { reader, _opening: opening })
    }
}

pub fn read_page(reader: &mut ArrowFile, index: usize, memory: &Arc<MemoryBudget>) -> Result<OwnedBatch> {
    let bound = reader.page_allocation_bound(index)?;
    let reservation = memory.reserve(bound)?;
    OwnedBatch::with_reservation(reader.read_page(index)?, reservation)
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

fn resolve_same_time(events: &[PageEvent], memory: &Arc<MemoryBudget>) -> Result<(Vec<PageEvent>, Vec<Arc<MemoryReservation>>)> {
    let mut result = Vec::new();
    let mut charges = Vec::new();
    let mut states = EntityStates::new();
    for event in events {
        let state = states.get(event, memory, || SameTimeState {
            calculator: AdmittedPolygonCalculator::new(None, Arc::clone(memory)),
            system_from: None, erased: false,
        })?;
        if state.erased { continue; }
        let header = event.header();
        if state.system_from != Some(event.system_from) {
            state.calculator.reset();
            state.system_from = Some(event.system_from);
        }
        if header.op == EventOp::Erase {
            state.calculator.visit(&header, |_| Ok(()))?;
            state.erased = true;
            charges.push(memory.reserve(row_bytes(event)?.checked_mul(2).ok_or_else(|| crate::invalid("Resolved row allocation overflow"))?)?);
            let mut marker = event.clone();
            marker.valid_time = Interval::ALL;
            result.push(marker);
            continue;
        }
        state.calculator.visit(&header, |polygon| {
            if header.position.is_some() || header.commit_position != 0 || header.op == EventOp::Redacted {
                charges.push(memory.reserve(row_bytes(event)?.checked_mul(2).ok_or_else(|| crate::invalid("Resolved row allocation overflow"))?)?);
                result.push(event.clone());
                return Ok(());
            }
            for (valid_from, valid_to, system_to) in polygon.ranges() {
                if system_to > event.system_from {
                    charges.push(memory.reserve(row_bytes(event)?.checked_mul(2).ok_or_else(|| crate::invalid("Resolved row allocation overflow"))?)?);
                    let mut event = event.clone();
                    event.valid_time = Interval::new(valid_from, valid_to)?;
                    result.push(event);
                }
            }
            Ok(())
        })?;
    }
    Ok((result, charges))
}

#[async_trait]
impl CompactionExecutor for SegmentCompactor {
    async fn execute(&self, job: &CompactionJob, cancellation: &CancellationToken) -> Result<PublishRecord> {
        let snapshot = self.snapshots.snapshot();
        let cut = snapshot.snapshot().catalog_cut();
        let view = HeldView::catalog(self.store.as_ref(), snapshot.clone(), cut).await?;
        let executor = self.clone();
        let job = job.clone();
        let cancellation = cancellation.child_token();
        let _cancel_on_drop = cancellation.clone().drop_guard();
        let work = IoRegion::inherit_reading(async move {
            IoRegion::reading(view, executor.execute_job(&job, snapshot, &cancellation)).await
        });
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || runtime.block_on(work)).await.map_err(|error| {
            rtdb_types::Anomaly::fault("rtdb.maintenance/compaction-worker", format!("Compaction worker failed: {error}"))
        })?
    }
}

impl SegmentCompactor {
    async fn execute_job(&self, job: &CompactionJob, snapshot: Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<PublishRecord> {
        let entry = snapshot.table_catalog().entry(&job.table).cloned().ok_or_else(|| crate::invalid("Compaction table has no recorded slug"))?;
        let mut retained_data = primary_data_budget(&self.memory);
        let mut retained_metadata = self.memory.scope_with_limit(RETAINED_INPUT_METADATA_BYTES.min(self.memory.limit_bytes() / 8));
        let (directory, outputs) = loop {
            let directory = tempfile::Builder::new().prefix("rtdb-compaction-").tempdir_in(&self.config.temporary_directory).map_err(crate::invalid)?;
            match self.merge_inputs(job, &snapshot, &entry.slug, directory.path(), &retained_data, &retained_metadata, cancellation).await {
                Err(error) if error.is(AnomalyKind::ResourceExhausted)
                    && (retained_data.peak_bytes() > 0 || retained_metadata.peak_bytes() > 0) => {
                    if cancellation.is_cancelled() { return Err(crate::closed()); }
                    directory.close().map_err(crate::invalid)?;
                    retained_data = self.memory.scope_with_limit(0);
                    retained_metadata = self.memory.scope_with_limit(0);
                }
                result => break (directory, result?),
            }
        };
        self.publish_outputs(job, &entry, directory.path(), outputs, cancellation).await
    }

    async fn merge_inputs(&self, job: &CompactionJob, snapshot: &PartitionValue, slug: &rtdb_format::keys::TableSlug, directory: &Path,
        retained_data: &Arc<MemoryBudget>, retained_metadata: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<Vec<MergeOutput>> {
        let mut inputs = Vec::new();
        let mut metadata = Vec::new();
        let mut input_bytes = 0u64;
        let _ = snapshot;
        for (index, input) in job.inputs.iter().enumerate() {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let key = input.trie().key.clone();
            let data_key = input.trie().data_key(slug)?;
            let meta_key = input.trie().metadata_key(slug)?;
            let data_local = self.store.cached_local_file(&data_key).await.map_err(crate::invalid)?;
            let metadata_local = self.store.cached_local_file(&meta_key).await.map_err(crate::invalid)?;
            let publication = None;
            let (data_object, metadata_object) = (input.data_object(), input.metadata_object());
            // An input this node's cache lacks may come whole from a zone peer before the reads below.
            for (local, key, expected) in [(data_local.is_some(), &data_key, &data_object), (metadata_local.is_some(), &meta_key, &metadata_object)] {
                if !local { self.store.prefetch_sealed(key, expected).await.map_err(crate::invalid)?; }
            }
            let data_size = if data_local.is_some() { 0 } else { self.store.head(&data_key).await.map_err(crate::invalid)?.size };
            let metadata_size = if metadata_local.is_some() { 0 } else { self.store.head(&meta_key).await.map_err(crate::invalid)?.size };
            if self.config.temporary_byte_limit != u64::MAX {
                let spilled = |key: &ObjectKey, size: u64, retained: &Arc<MemoryBudget>| if spills_input(self.store.as_ref(), key, size, retained) { size } else { 0 };
                input_bytes = input_bytes.checked_add(spilled(&data_key, data_size, retained_data))
                    .and_then(|bytes| bytes.checked_add(spilled(&meta_key, metadata_size, retained_metadata)))
                    .ok_or_else(|| crate::invalid("Input file size overflow"))?;
                if input_bytes > self.config.temporary_byte_limit {
                    return Err(crate::invalid("Compaction temporary disk budget exceeded"));
                }
            }
            let data = match data_local {
                Some(file) => PrimaryData::Local { file, retained: Arc::clone(retained_data) },
                None => PrimaryData::cached(&self.store, &data_key, Some(&data_object), directory.join(format!("input-{index}.arrow")),
                    data_size, &self.memory, retained_data, cancellation).await?,
            };
            metadata.push(match metadata_local {
                Some(local) => open_local_metadata(local, &self.memory, retained_metadata, publication)?,
                None => open_metadata(&self.store, &meta_key, Some(&metadata_object), &directory.join(format!("meta-{index}.arrow")),
                    metadata_size, &self.memory, retained_metadata, cancellation, publication).await?,
            });
            let data = data.read(&self.memory, cancellation, Ok)?;
            inputs.push(InputSegment { key, data, cap: input.cap() });
        }
        let keyed = job.table.is_owned_event_data();
        let topology = job.table.is_owned_world_topology();
        let include_origins = inputs.iter().any(|input| input.data.reader.schema().index_of(rtdb_format::data::EVENT_ORIGIN_FIELD).is_ok());
        if inputs.iter().any(|input| input.data.reader.schema().index_of(rtdb_format::data::ENTITY_KEY_FIELD).is_ok() != keyed) {
            return Err(crate::invalid("Compaction input does not have the required entity-key layout"));
        }
        let include_positions = inputs.iter().any(|input| input.data.reader.schema().index_of(rtdb_format::data::EVENT_POSITION_FIELD).is_ok());
        if include_positions && inputs.iter().any(|input| input.data.reader.schema().index_of(rtdb_format::data::EVENT_POSITION_FIELD).is_err()) {
            return Err(crate::invalid("Positioned history cannot mix with unpositioned primary pages"));
        }
        let redacted_leg = inputs.iter().any(|input| input.data.reader.schema().field_with_name("op").is_ok_and(|op| {
            matches!(op.data_type(), DataType::Union(fields, _) if fields.iter().any(|(_, field)| field.name() == "redacted"))
        }));
        let put = merged_put_schema(&inputs)?.map(Arc::new);
        let tasks = planner::plan(&metadata, &job.part)?;
        drop(metadata);
        let mut sources: Vec<_> = (0..inputs.len()).collect();
        sources.sort_by(|&left, &right| inputs[left].key.scan_precedence().cmp(&inputs[right].key.scan_precedence()));
        let mut source_precedence = vec![0; inputs.len()];
        for (priority, source) in sources.into_iter().enumerate() {
            source_precedence[source] = priority;
        }
        let initial_recency = if job.recency_mode == RecencyMode::Partition { None } else { job.output.recency() };
        let initial_schema = OutputSchema {
            put, iid_encoding: None, recency: false, keyed, topology, include_origins, include_positions, redacted_leg,
        }.with_recency_layout(initial_recency);
        let retain_multiple = job.recency_mode == RecencyMode::Preserve
            && (2..=RETAINED_MERGE_TASKS).contains(&tasks.len());
        let mut retain = initial_schema.supports_retention() && (tasks.len() == 1 || retain_multiple);
        let plan = MergePlan { tasks, source_precedence };
        let initial_path = directory.join("merged-0.arrow");
        loop {
            let mut initial = MergeOutput::pending(initial_path.clone(), initial_recency, &job.part, initial_schema.clone());
            if !retain {
                initial.start_spill(&self.config, &self.memory, cancellation)?;
            }
            match self.merge_tasks(job, &mut inputs, &plan, initial, cancellation).await {
                // The next task can run out of scratch before it can spill the retained pages.
                Err(error) if retain && retain_multiple && error.is(AnomalyKind::ResourceExhausted) => {
                    if cancellation.is_cancelled() { return Err(crate::closed()); }
                    remove_temporary_file(&initial_path)?;
                    retain = false;
                }
                result => return result,
            }
        }
    }

    async fn merge_tasks(&self, job: &CompactionJob, inputs: &mut [InputSegment], plan: &MergePlan, initial: MergeOutput,
        cancellation: &CancellationToken) -> Result<Vec<MergeOutput>> {
        let positioned_history = TableRef::owned_schema(&job.table.schema);
        let historical_ceiling = initial.recency.map(|date| {
            partition_ceiling(date).ok_or_else(|| crate::invalid("Historical output partition is outside the timestamp range"))
        }).transpose()?;
        let mut outputs = vec![initial];
        let mut mask = job.erasure.as_ref().map(|mask| (mask.witness(), mask.cursor(&self.memory)));
        for task in &plan.tasks {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let mut rows = Vec::new();
            let mut charges = Vec::new();
            let mut erase_times = BTreeMap::new();
            let mut pages = Vec::with_capacity(task.pages.len());
            for page in &task.pages {
                let input = &mut inputs[page.segment];
                let batch = read_page(&mut input.data.reader, page.page, &self.memory)?;
                let _decoded = self.memory.reserve(decoded_bound(batch.batch())?)?;
                let mut events = EventBatch::new(batch.batch().clone())?.page_events()?;
                // A fork ancestor's file shows the fork none of its assertions above the cap, as every read skips them;
                // its erases stay, as reads apply them. This runs before every other rule, so none of them sees a
                // capped event.
                if let Some(cap) = input.cap {
                    events.retain(|event| event.op == EventOp::Erase || event.system_from <= cap);
                }
                if input.key.level() == 0 && !positioned_history && needs_same_time_resolution(&events) {
                    let (resolved, reservations) = resolve_same_time(&events, &self.memory)?;
                    events = resolved;
                    charges.extend(reservations);
                }
                let path = if job.part.len() > task.path.len() { &job.part } else { &task.path };
                events.retain(|event| planner::matches_path(event.iid, path));
                charges.push(event_reservation(&self.memory, &events, 2)?);
                pages.push((page.segment, events));
            }
            if let Some((witness, cursor)) = &mut mask {
                let mut iids: Vec<Iid> = pages.iter().filter(|(segment, _)| job.inputs[*segment].admitted() < *witness)
                    .flat_map(|(_, events)| events.iter().map(|event| event.iid)).collect();
                iids.sort_unstable();
                iids.dedup();
                let latest = cursor.latest(&iids).await?;
                for (segment, events) in &mut pages {
                    let admitted = job.inputs[*segment].admitted();
                    events.retain(|event| latest.get(&event.iid).is_none_or(|erased| *erased <= admitted));
                }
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
            let mut states = EntityStates::new();
            let mut buckets: BTreeMap<usize, Vec<PageEvent>> = BTreeMap::new();
            let mut bucket_charges = Vec::new();
            let mut previous = None;
            while let Some((stream, row)) = heap.next() {
                let event = &rows[stream].events[row];
                let (mut recency, superseded_at_horizon) = if positioned_history {
                    if event.op == EventOp::Erase {
                        return Err(crate::invalid("Owned erasure requires its ordered custody successor"));
                    }
                    let coordinate = event.position.map(|position| (event.iid, position));
                    // The receiver checks the contents of every occurrence at
                    // this coordinate before it can select the replacement.
                    if coordinate.is_some() && previous == coordinate { continue; }
                    previous = coordinate;
                    (Timestamp::MAX, false)
                } else {
                    let calculator = states.get(event, &self.memory, || AdmittedPolygonCalculator::new(None, Arc::clone(&self.memory)))?;
                    let Some(bounds) = calculator.visit(&event.header(), |polygon| {
                        let superseded = job.horizon.is_some_and(|horizon| {
                            polygon.ranges().all(|(lower, upper, system_to)| {
                                system_cell_closed(lower.0, upper.0, system_to.0, horizon.0)
                            })
                        });
                        Ok((polygon.recency(), superseded))
                    })? else { continue; };
                    bounds
                };
                // Splitting an erase from same-time events lets trie precedence override operation order.
                let marker = event.op == EventOp::Erase || erase_times.contains_key(&same_time_key(event));
                if superseded_at_horizon && !marker { continue; }
                if marker {
                    recency = Timestamp::MAX;
                } else if event.position.is_some() || event.commit_position != 0 || event.op == EventOp::Redacted {
                    recency = recency.max(event.system_from);
                }
                let date = if job.recency_mode == RecencyMode::Partition {
                    historical_partition(recency, self.config.recency_partition)?
                } else {
                    None
                };
                let target = if let Some(date) = date {
                    if let Some(index) = outputs.iter().position(|output| output.recency == Some(date)) { index }
                    else {
                        if matches!(outputs[0].pages, MergePages::Retained(_)) {
                            outputs[0].start_spill(&self.config, &self.memory, cancellation)?;
                        }
                        let index = outputs.len();
                        let schema = outputs[0].schema.clone().with_recency_layout(Some(date));
                        let directory = outputs[0].path.parent().ok_or_else(|| crate::invalid("Merge path has no parent"))?;
                        let mut output = MergeOutput::pending(directory.join(format!("merged-{index}.arrow")), Some(date), &job.part, schema);
                        output.start_spill(&self.config, &self.memory, cancellation)?;
                        outputs.push(output);
                        index
                    }
                } else { 0 };
                bucket_charges.push(self.memory.reserve(row_bytes(event)?.checked_mul(2).ok_or_else(|| crate::invalid("Output row allocation overflow"))?)?);
                let mut event = event.clone();
                if revoked_custody(&event, &job.revoked_custody)? {
                    event.op = EventOp::Delete;
                }
                event.recency = match (outputs[target].schema.recency, job.recency_mode) {
                    (false, _) => None,
                    (true, RecencyMode::Partition) => Some(recency),
                    (true, RecencyMode::Preserve) => {
                        let ceiling = historical_ceiling.ok_or_else(|| crate::invalid("Historical output has no recency ceiling"))?;
                        let source = &inputs[task.pages[stream].segment];
                        Some(preserved_recency(event.recency, source.key.recency(), ceiling)?)
                    }
                };
                buckets.entry(target).or_default().push(event);
            }
            drop(states);
            for (index, events) in buckets {
                outputs[index].write(&events, task.path.clone(), &self.config, &self.memory, cancellation)?;
            }
            tokio::task::yield_now().await;
        }
        Ok(outputs)
    }
}

/// Whether `event` is a version of a protected row in one of `revoked`, which a read already takes as erased: written
/// as a delete over the same valid time, it keeps masking the versions beneath it without its sealed cells.
fn revoked_custody(event: &PageEvent, revoked: &std::collections::BTreeSet<[u8; 16]>) -> Result<bool> {
    if revoked.is_empty() || event.op != EventOp::Put { return Ok(false); }
    Ok(match event.put_cell(rtdb_index::visibility::CUSTODY_GROUP_COLUMN, &LogicalType::Nothing)?.as_ref() {
        rtdb_types::Value::Binary(group) | rtdb_types::Value::FixedSizeBinary(group) => {
            <[u8; 16]>::try_from(group.as_slice()).is_ok_and(|group| revoked.contains(&group))
        }
        _ => false,
    })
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
    fn pending(path: PathBuf, recency: Option<CivilDate>, part: &[u8], schema: OutputSchema) -> Self {
        Self { path, part: part.to_vec(), recency, schema, pages: MergePages::Retained(RetainedPages::default()), leaves: Vec::new() }
    }

    fn start_spill(&mut self, config: &MergeConfig, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let MergePages::Retained(retained) = &mut self.pages else { return Err(crate::invalid("Merge spill already started")); };
        let directory = self.path.parent().ok_or_else(|| crate::invalid("Merge path has no parent"))?;
        let writer = ArrowFileWriter::new_bounded_reserved(create_file(&self.path)?, self.schema.schema()?.as_ref(), disk_remaining(directory, config.temporary_byte_limit)?, memory)?;
        let batches = std::mem::take(&mut retained.batches);
        self.pages = MergePages::Writing(writer);
        for batch in batches {
            self.spill_page(&batch, config, memory, cancellation)?;
        }
        Ok(())
    }

    fn write(&mut self, events: &[PageEvent], path: Vec<u8>, config: &MergeConfig, memory: &Arc<MemoryBudget>,
        cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        if events.is_empty() { return Ok(()); }
        let candidate = if let MergePages::Retained(retained) = &mut self.pages && events.len() <= config.page_size {
            // Appended origin and topology columns can hold separate buffer reservations.
            let page_memory = memory.scope();
            let batch = self.schema.batch(events, &page_memory)?;
            let bytes = page_memory.used_bytes();
            if bytes <= RETAINED_MERGE_BYTES - retained.bytes
                && batch.batch().schema() == self.schema.schema()?
            {
                retained.bytes += bytes;
                retained.batches.push(batch);
                self.record_leaf(path, events);
                return Ok(());
            }
            retained.batches.is_empty().then_some(batch)
        } else { None };
        if matches!(self.pages, MergePages::Retained(_)) { self.start_spill(config, memory, cancellation)?; }
        let batch = match candidate { Some(batch) => batch, None => self.schema.batch(events, memory)? };
        self.spill_page(&batch, config, memory, cancellation)?;
        self.record_leaf(path, events);
        Ok(())
    }

    fn spill_page(&mut self, batch: &OwnedBatch, config: &MergeConfig, memory: &Arc<MemoryBudget>,
        cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let MergePages::Writing(writer) = &mut self.pages else { return Err(crate::invalid("Merge file already ended")); };
        limit_writer(writer, self.path.parent().ok_or_else(|| crate::invalid("Merge path has no parent"))?, config.temporary_byte_limit)?;
        writer.write_event_page(batch.batch(), memory)
    }

    fn record_leaf(&mut self, path: Vec<u8>, events: &[PageEvent]) {
        self.leaves.push(layout::Leaf { page: self.leaves.len(), path, rows: events.len(), min_recency: events.iter().filter_map(|event| event.recency).min(), max_recency: events.iter().filter_map(|event| event.recency).max() });
    }

    fn finish(&mut self, config: &MergeConfig, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        if let MergePages::Retained(retained) = &self.pages {
            if !retained.batches.is_empty() { return Ok(()); }
            self.start_spill(config, memory, cancellation)?;
        }
        let MergePages::Writing(mut writer) = std::mem::replace(&mut self.pages, MergePages::Spilled) else {
            return Err(crate::invalid("Merge file already ended"));
        };
        limit_writer(&mut writer, self.path.parent().ok_or_else(|| crate::invalid("Merge path has no parent"))?, config.temporary_byte_limit)?;
        writer.finish()?;
        Ok(())
    }

    fn normalize(&mut self, config: &MergeConfig, memory: &Arc<MemoryBudget>, data: &Path, meta: &Path,
        cancellation: &CancellationToken) -> Result<(u64, rtdb_format::log::proto::publication::Summary, RunIndexRef)> {
        let result = layout::normalize(self, config, memory, data, meta, cancellation);
        if !matches!(self.pages, MergePages::Retained(_)) || !result.as_ref().is_err_and(|error| error.is(AnomalyKind::ResourceExhausted)) {
            return result;
        }
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        for path in [data, meta] {
            remove_temporary_file(path)?;
        }
        self.start_spill(config, memory, cancellation)?;
        self.finish(config, memory, cancellation)?;
        layout::normalize(self, config, memory, data, meta, cancellation)
    }
}

/// The catalog records a file's data object and digest but not its metadata object, so an input cannot be opened.
#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::data::StoredOperation;
    use rtdb_format::data::{StoredEvent, build_event_batch};
    use rtdb_types::{Iid, Value};

    #[test]
    fn layout_uses_recency_and_iid_runs_for_every_historical_partition() {
        let plain = OutputSchema { put: None, iid_encoding: None, recency: false, keyed: false,
            topology: false, include_origins: false, include_positions: false, redacted_leg: false };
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
        use rtdb_types::kernel::Pos;

        let memory = MemoryBudget::new(8 << 20);
        let directory = tempfile::tempdir().map_err(crate::invalid)?;
        let compactor = SegmentCompactor::new(
            Arc::new(rtdb_storage::MemoryStore::default()),
            Arc::new(rtdb_index::PartitionState::empty(rtdb_trie::TrieConfig::default(), rtdb_types::IidKey::for_tests())?),
            Arc::clone(&memory),
            rtdb_format::keys::CURRENT_STORAGE_VERSION,
            StorageEpoch(0),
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
        let schema = OutputSchema { put: None, iid_encoding: None, recency: false, keyed: false,
            topology: false, include_origins: false, include_positions: false, redacted_leg: false };
        for (table, recency_mode) in [
            (TableRef::new("xt", "idempotency_receipts"), RecencyMode::Preserve),
            (TableRef::new("public", "docs"), RecencyMode::Partition),
        ] {
            let data = PrimaryReader { _opening: memory.reserve(bytes.len())?, reader: ArrowFile::open(Arc::clone(&bytes), None)? };
            let mut inputs = [InputSegment { data, key: TrieKey::l0(Pos(3))?, cap: None }];
            let job = CompactionJob {
                table, base: Pos(4), inputs: Vec::new(), part: Vec::new(),
                output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode,
                revoked_custody: Default::default(), erasure: None, horizon: None,
            };
            let path = directory.path().join(format!("{}.arrow", job.table.table));
            let initial = MergeOutput::pending(path, None, &[], schema.clone());
            let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, &CancellationToken::new()).await?;
            let [current] = output.as_slice() else { panic!("expected one current output") };
            let MergePages::Retained(pages) = &current.pages else { panic!("expected a retained page") };
            let [page] = pages.batches.as_slice() else { panic!("expected one page") };
            let events = EventBatch::new(page.batch().clone())?;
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
    async fn merged_capped(rows: &[StoredEvent], horizon: Option<Timestamp>, cap: Option<Timestamp>) -> Result<Vec<StoredEvent>> {
        use rtdb_types::kernel::Pos;

        let memory = MemoryBudget::new(8 << 20);
        let directory = tempfile::tempdir().map_err(crate::invalid)?;
        let compactor = SegmentCompactor::new(
            Arc::new(rtdb_storage::MemoryStore::default()),
            Arc::new(rtdb_index::PartitionState::empty(rtdb_trie::TrieConfig::default(), rtdb_types::IidKey::for_tests())?),
            Arc::clone(&memory),
            rtdb_format::keys::CURRENT_STORAGE_VERSION,
            StorageEpoch(0),
            MergeConfig::default(),
        )?;
        let batch = build_event_batch(rows, None, None)?;
        let bytes: Arc<[u8]> = rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch))?.into();
        let plan = MergePlan {
            tasks: vec![planner::Task { path: Vec::new(), pages: vec![planner::Page { segment: 0, page: 0 }] }],
            source_precedence: vec![0],
        };
        let schema = OutputSchema { put: None, iid_encoding: None, recency: false, keyed: false,
            topology: false, include_origins: false, include_positions: false, redacted_leg: false };
        let data = PrimaryReader { _opening: memory.reserve(bytes.len())?, reader: ArrowFile::open(Arc::clone(&bytes), None)? };
        let mut inputs = [InputSegment { data, key: TrieKey::l0(Pos(3))?, cap }];
        let job = CompactionJob {
            table: TableRef::new("xt", "idempotency_receipts"), base: Pos(4), inputs: Vec::new(), part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
            revoked_custody: Default::default(), erasure: None, horizon,
        };
        let initial = MergeOutput::pending(directory.path().join("merged.arrow"), None, &[], schema);
        let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, &CancellationToken::new()).await?;
        let [current] = output.as_slice() else { panic!("expected one current output") };
        let MergePages::Retained(pages) = &current.pages else { return Ok(Vec::new()) };
        let mut events = Vec::new();
        for page in &pages.batches {
            let batch = EventBatch::new(page.batch().clone())?;
            for index in 0..batch.len() {
                events.push(batch.read_event(index)?);
            }
        }
        Ok(events)
    }

    #[tokio::test]
    async fn an_erasure_rewrite_recomputes_the_bounds_and_bloom_its_erased_rows_set() -> Result<()> {
        use rtdb_format::{bloom::BloomFilter, metadata::MetadataNode};
        use rtdb_types::kernel::Pos;
        use crate::erase_mask::tests::{Paged, mask};

        let memory = MemoryBudget::new(8 << 20);
        let directory = tempfile::tempdir().map_err(crate::invalid)?;
        let compactor = SegmentCompactor::new(
            Arc::new(rtdb_storage::MemoryStore::default()),
            Arc::new(rtdb_index::PartitionState::empty(rtdb_trie::TrieConfig::default(), rtdb_types::IidKey::for_tests())?),
            Arc::clone(&memory),
            rtdb_format::keys::CURRENT_STORAGE_VERSION,
            StorageEpoch(0),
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
        let schema = OutputSchema { put: Some(Arc::new(fields)), iid_encoding: None, recency: false, keyed: false,
            topology: false, include_origins: false, include_positions: false, redacted_leg: false };
        let erasure = mask(Paged::new(16, vec![(Pos(5), vec![Iid([1; 16]), Iid([4; 16])])]), Pos(5)).await;
        let input = crate::job::tests::input(1, rtdb_trie::FileClass::Current, None);
        assert!(input.admitted() < erasure.witness(), "the input is tainted by the erase");
        let data = PrimaryReader { _opening: memory.reserve(bytes.len())?, reader: ArrowFile::open(Arc::clone(&bytes), None)? };
        let mut inputs = [InputSegment { data, key: TrieKey::l0(Pos(3))?, cap: None }];
        let job = CompactionJob {
            table: TableRef::new("public", "docs"), base: Pos(5), inputs: vec![input], part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
            revoked_custody: Default::default(), erasure: Some(erasure), horizon: None,
        };
        let initial = MergeOutput::pending(directory.path().join("merged.arrow"), None, &[], schema);
        let mut output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, &CancellationToken::new()).await?;
        let [current] = output.as_mut_slice() else { panic!("expected one current output") };
        let (data, meta) = (directory.path().join("rewritten.arrow"), directory.path().join("rewritten.meta.arrow"));
        current.normalize(&MergeConfig::default(), &memory, &data, &meta, &CancellationToken::new())?;

        let metadata = MetadataFile::read_reader(File::open(meta).map_err(crate::invalid)?)?;
        let leaves: Vec<_> = metadata.nodes().iter()
            .filter_map(|node| match node { MetadataNode::Leaf { columns, .. } => Some(columns), _ => None }).collect();
        let [columns] = leaves.as_slice() else { panic!("expected one page") };
        let statistics = columns.statistics()?;
        let value = statistics.root_column("value").expect("the page records its value column");
        assert_eq!((value.bound("numbers", "min"), value.bound("numbers", "max")), (Some(5.0), Some(7.0)),
            "the bounds the erased rows set are recomputed from the rows that remain");
        let name = statistics.root_column("name").and_then(|column| column.bloom()).expect("the page records a bloom of its names");
        let bloom = BloomFilter::from_bytes(name)?;
        assert!(bloom.contains_value(&Value::Utf8("kept".into()))?);
        for erased in ["lowest", "highest"] {
            assert!(!bloom.contains_value(&Value::Utf8(erased.into()))?, "the bloom no longer holds {erased}");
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
    async fn a_version_superseded_at_or_before_the_horizon_is_dropped_and_the_one_in_force_there_is_kept() -> Result<()> {
        let rows = versions(&[(40, StoredOperation::Delete), (20, StoredOperation::Delete), (10, StoredOperation::Delete)]);
        assert_eq!(merged_under(&rows, None).await?, rows, "without a horizon every version is kept");
        assert_eq!(merged_under(&rows, Some(Timestamp(25))).await?, rows[..2],
            "a read at 25 or later sees the version from 20 or the one from 40, never the one from 10");
        assert_eq!(merged_under(&rows, Some(Timestamp(20))).await?, rows[..2],
            "the version from 10 is in force until 20 exclusive, so a horizon at its successor's time drops it");
        assert_eq!(merged_under(&rows, Some(Timestamp(19))).await?, rows, "a read at 19 still sees the version from 10");
        Ok(())
    }

    #[tokio::test]
    async fn a_capped_input_merges_as_if_its_assertions_above_the_cap_were_never_written_and_keeps_its_erases() -> Result<()> {
        let rows = versions(&[
            (50, StoredOperation::Delete), (40, StoredOperation::Erase), (20, StoredOperation::Delete), (10, StoredOperation::Delete),
        ]);
        for horizon in [None, Some(Timestamp(45)), Some(Timestamp(15))] {
            assert_eq!(merged_capped(&rows, horizon, Some(Timestamp(20))).await?, merged_under(&rows[1..], horizon).await?,
                "under {horizon:?}, the assertion at 50 is the parent's after the cut and the erase at 40 still reaches the fork");
        }
        assert_eq!(merged_capped(&rows, None, Some(Timestamp(5))).await?, merged_under(&rows[1..2], None).await?,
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
        let directory = tempfile::tempdir().unwrap();
        let previous_limit = 16 * 1024 * 1024 * 1024;
        let file = create_file(&directory.path().join("spilled.arrow")).unwrap();
        file.set_len(previous_limit + 1).unwrap();
        assert!(check_disk(directory.path(), MergeConfig::default().temporary_byte_limit, 1).is_ok());
        assert!(check_disk(directory.path(), previous_limit, 0).is_err());
    }

    #[test]
    fn a_memory_refusal_is_recognised_by_its_kind_not_its_code() {
        let refused = MemoryBudget::new(1).reserve(2).map(drop);
        assert_eq!(if_memory_available(refused).unwrap(), None);
        let storage = rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Busy, "rtdb.storage/memory-limit", "full").with_kind(AnomalyKind::ResourceExhausted);
        assert_eq!(if_memory_available::<()>(Err(storage)).unwrap(), None);
        let code_only = rtdb_types::Anomaly::incorrect("rtdb/memory-budget-exceeded", "a code alone is not a refusal");
        assert_eq!(if_memory_available::<()>(Err(code_only)).unwrap_err().code, "rtdb/memory-budget-exceeded");
        assert!(MemoryBudget::new(1).try_reserve(2).is_none());
    }

    struct WholeInput(bytes::Bytes);

    #[async_trait]
    impl ObjectStore for WholeInput {
        fn supports_scan_ranges(&self, _: &ObjectKey) -> bool { false }

        async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<rtdb_storage::StoredObject> {
            Ok(rtdb_storage::StoredObject { key: key.clone(), size: self.0.len() as u64 })
        }

        fn whole_object_allocation(&self, _: &ObjectKey, length: usize) -> rtdb_storage::Result<rtdb_storage::ObjectReadAllocation> {
            Ok(rtdb_storage::ObjectReadAllocation { retained_bytes: length, scratch_bytes: length })
        }

        async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> rtdb_storage::Result<rtdb_storage::RetainedBytes> {
            assert!(reservation.covers(&self.whole_object_allocation(key, self.0.len())?));
            reservation.finish(self.0.clone())
        }

        async fn get_expecting_sealed(&self, key: &ObjectKey, _expected: &ExpectedObject) -> rtdb_storage::Result<bytes::Bytes> { self.get(key).await }
        async fn get(&self, _: &ObjectKey) -> rtdb_storage::Result<bytes::Bytes> { unreachable!() }
        async fn get_range(&self, _: &ObjectKey, _: std::ops::Range<u64>) -> rtdb_storage::Result<bytes::Bytes> { unreachable!() }
        async fn put(&self, _: &ObjectKey, _: bytes::Bytes) -> rtdb_storage::Result<()> { unreachable!() }
        async fn put_file(&self, _: &ObjectKey, _: &Path) -> rtdb_storage::Result<()> { unreachable!() }
        async fn list(&self, _: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<rtdb_storage::StoredObject>> { unreachable!() }
        async fn delete(&self, _: &ObjectKey) -> rtdb_storage::Result<()> { unreachable!() }
    }

    #[tokio::test]
    async fn compaction_downloads_whole_only_inputs_under_a_complete_reservation() -> Result<()> {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("input.arrow");
        let input = WholeInput(bytes::Bytes::from(vec![7; 2 << 20]));
        let memory = MemoryBudget::new(4 << 20);
        let mut file = download(&input, &memory, &ObjectKey::new("input.arrow")?, &path, &CancellationToken::new()).await?;
        let mut body = Vec::new();
        file.read_to_end(&mut body).map_err(crate::invalid)?;
        assert_eq!(body.as_slice(), input.0.as_ref());
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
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
        let store = WholeInput(rtdb_format::ipc::write_file(page.schema_ref(), std::slice::from_ref(&page))?.into());
        let size = store.0.len();
        let key = ObjectKey::new("data.arrow")?;
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(8 << 20);
        let retained = memory.scope_with_limit(size);
        let cancellation = CancellationToken::new();
        let first_path = directory.path().join("first.arrow");
        let second_path = directory.path().join("second.arrow");
        let first = PrimaryData::stored(&store, &key, None, first_path.clone(), size as u64, &memory, &retained, &cancellation).await?;
        let second = PrimaryData::stored(&store, &key, None, second_path.clone(), size as u64, &memory, &retained, &cancellation).await?;
        let mut first = first.read(&memory, &cancellation, Ok)?;
        let mut second = second.read(&memory, &cancellation, Ok)?;
        assert!(!first_path.exists());
        assert!(second_path.exists());
        assert_eq!(retained.used_bytes(), size);

        let batch = read_page(&mut first.reader, 0, &memory)?;
        let spilled = read_page(&mut second.reader, 0, &memory)?;
        assert_eq!(batch.batch(), spilled.batch());
        let events = EventBatch::new(batch.batch().clone())?.page_events()?;
        let output = copy_compaction_batch(&events, Some(fields), None, false, false, &memory)?;
        drop((first, second, batch, spilled));
        assert_eq!(retained.used_bytes(), size);
        drop(events);
        assert_eq!(retained.used_bytes(), 0);
        assert_eq!(EventBatch::new(output.batch().clone())?.header(0)?.system_from, Timestamp(10));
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
        let store = WholeInput(rtdb_format::ipc::write_file(page.schema_ref(), std::slice::from_ref(&page))?.into());
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("spill.arrow");
        let memory = MemoryBudget::new(8 << 20);
        let retained = primary_data_budget(&memory);
        let cancellation = CancellationToken::new();
        let data = PrimaryData::stored(&store, &ObjectKey::new("data.arrow")?, None, path.clone(), store.0.len() as u64,
            &memory, &retained, &cancellation).await?;
        let mut attempts = 0;
        data.read(&memory, &cancellation, |mut input| {
            attempts += 1;
            let batch = read_page(&mut input.reader, 0, &memory)?;
            if attempts == 1 {
                assert!(!path.exists());
                assert_eq!(retained.used_bytes(), store.0.len());
                memory.reserve(memory.limit_bytes() - memory.used_bytes() + 1)?;
            }
            assert_eq!(retained.used_bytes(), 0);
            let header = EventBatch::new(batch.batch().clone())?.header(0)?;
            assert_eq!(header.op, EventOp::Delete);
            assert_eq!(header.system_from, Timestamp(10));
            Ok(())
        })?;
        assert_eq!(attempts, 2);
        assert_eq!(std::fs::read(path).map_err(crate::invalid)?.as_slice(), store.0.as_ref());
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn local_compaction_input_lends_admitted_arrow_page_bytes() -> Result<()> {
        let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))]);
        let event = StoredEvent {
            position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(17))])),
        };
        let page = build_event_batch(&[event], Some(fields), None)?;
        let options = arrow_ipc::writer::IpcWriteOptions::try_new(64, false, arrow_ipc::MetadataVersion::V5).map_err(crate::invalid)?;
        let mut writer = arrow_ipc::writer::FileWriter::try_new_with_options(Vec::new(), page.schema_ref(), options).map_err(crate::invalid)?;
        writer.write(&page).map_err(crate::invalid)?;
        let bytes = writer.into_inner().map_err(crate::invalid)?;
        let directory = tempfile::tempdir().map_err(crate::invalid)?;
        let store = rtdb_storage::LocalStore::open(directory.path())?;
        let key = ObjectKey::new("data.arrow")?;
        store.put(&key, bytes.into()).await?;
        let mapped = store.local_file(&key).await?.unwrap();
        let copied = store.local_file(&key).await?.unwrap();
        store.delete(&key).await?;

        let memory = MemoryBudget::new(8 << 20);
        for (file, retain) in [(mapped, true), (copied, false)] {
            let retained = if retain { primary_data_budget(&memory) } else { memory.scope_with_limit(0) };
            let data = PrimaryData::Local { file, retained: Arc::clone(&retained) };
            let (batch, bound, mapped_bytes) = data.read(&memory, &CancellationToken::new(), |mut input| {
                let bound = input.reader.page_allocation_bound(0)?;
                let batch = read_page(&mut input.reader, 0, &memory)?;
                let mapped_bytes = if retain { input.reader.encoded_page_size(0)? } else { 0 };
                Ok((batch, bound, mapped_bytes))
            })?;
            assert_eq!(batch.batch(), &page);
            assert_eq!(memory.used_bytes(), bound + mapped_bytes);
            assert_eq!(retained.used_bytes(), mapped_bytes);
            assert_eq!(retained.peak_bytes(), mapped_bytes);
            drop(batch);
            assert_eq!(retained.used_bytes(), 0);
            assert_eq!(memory.used_bytes(), 0);
        }
        store.close_and_wait().await;
        Ok(())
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
        let key = ObjectKey::new("data.arrow")?;
        let remote = Arc::new(rtdb_storage::MemoryStore::default());
        remote.put(&key, bytes).await?;
        let directory = tempfile::tempdir().map_err(crate::invalid)?;
        let cache = rtdb_storage::disk_cache::DiskCache::open(directory.path().join("cache"), 16 << 20, MemoryBudget::new(16 << 20))?;
        let store = cache.scope(ObjectKey::new("db")?, remote)?;
        let memory = MemoryBudget::new(32 << 20);
        let window_bytes = INPUT_WINDOW_BYTES as usize;
        let retained = primary_data_budget(&memory);
        let cancellation = CancellationToken::new();
        let spill = directory.path().join("input.arrow");

        for full_window_declined in [false, true] {
            let occupied = full_window_declined.then(|| retained.reserve(1)).transpose()?;
            let earlier_pages_retained = if full_window_declined { 0 } else { window_bytes };
            let last_page_retained = if full_window_declined { tail_bytes } else { 0 };
            let occupied_bytes = usize::from(full_window_declined);
            let data = PrimaryData::cached(&store, &key, None, spill.clone(), size, &memory, &retained, &cancellation).await?;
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
            assert_eq!(first_read.batch(), &first);
            assert_eq!(second_read.batch(), &second);
            assert_eq!(crossing_read.batch(), &crossing);
            assert_eq!(last_read.batch(), &last);
            drop(first_read);
            assert_eq!(retained.used_bytes(), expected_retained);
            drop(second_read);
            assert_eq!(retained.used_bytes(), last_page_retained + occupied_bytes);
            drop(last_read);
            assert_eq!(retained.used_bytes(), occupied_bytes);
            drop((crossing_read, occupied));
            assert_eq!(memory.used_bytes(), 0);
        }
        assert!(!spill.exists());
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
        let key = ObjectKey::new("data.arrow")?;
        let remote = Arc::new(rtdb_storage::MemoryStore::default());
        remote.put(&key, bytes.clone()).await.unwrap();
        let directory = tempfile::tempdir().unwrap();
        let cache = rtdb_storage::disk_cache::DiskCache::open(directory.path().join("cache"), 64 << 20, MemoryBudget::new(64 << 20)).unwrap();
        let store = cache.scope(ObjectKey::new("db")?, remote).unwrap();
        assert!(store.keeps_scan_ranges(&key));
        let memory = MemoryBudget::new(64 << 20);
        let retained = primary_data_budget(&memory);
        let cancellation = CancellationToken::new();
        let spill = directory.path().join("input.arrow");

        let data = PrimaryData::cached(&store, &key, None, spill.clone(), bytes.len() as u64, &memory, &retained, &cancellation).await?;
        assert!(matches!(data, PrimaryData::Ranged(_)));
        let batch = {
            let memory = Arc::clone(&memory);
            let cancellation = cancellation.clone();
            tokio::task::spawn_blocking(move || {
                data.read(&memory, &cancellation, |mut input| read_page(&mut input.reader, 0, &memory))
            }).await.map_err(crate::invalid)??
        };
        assert!(!spill.exists());
        let mut expected = ArrowFile::open(Arc::from(bytes.as_ref()), None)?;
        assert_eq!(batch.batch(), &expected.read_page(0)?);
        drop(batch);
        assert_eq!(memory.used_bytes(), 0);

        assert!(matches!(PrimaryData::cached(&store, &key, None, spill.clone(), bytes.len() as u64, &memory, &memory.scope_with_limit(bytes.len()), &cancellation).await?,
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
        let store: Arc<dyn ObjectStore> = Arc::new(WholeInput(bytes.clone()));
        let key = ObjectKey::new("metadata.arrow")?;
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(8 << 20);
        let retained = memory.scope_with_limit(size);
        let cancellation = CancellationToken::new();
        let first_path = directory.path().join("first.arrow");
        let second_path = directory.path().join("second.arrow");
        let first = open_metadata(&store, &key, None, &first_path, size as u64, &memory, &retained, &cancellation, None).await?;
        assert!(!first_path.exists());
        assert_eq!(retained.used_bytes(), size);

        let second = open_metadata(&store, &key, None, &second_path, size as u64, &memory, &retained, &cancellation, None).await?;
        assert_eq!(std::fs::read(second_path).map_err(crate::invalid)?.as_slice(), bytes.as_ref());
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

        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(256 << 20);
        let cancellation = CancellationToken::new();
        let key = ObjectKey::new("input.arrow")?;
        for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
            let compress = |batch: &RecordBatch| -> Result<Bytes> {
                let options = IpcWriteOptions::default().try_with_compression(Some(codec)).map_err(crate::invalid)?;
                let mut writer = FileWriter::try_new_with_options(Vec::new(), batch.schema_ref(), options).map_err(crate::invalid)?;
                writer.write(batch).map_err(crate::invalid)?;
                let bytes = Bytes::from(writer.into_inner().map_err(crate::invalid)?);
                assert!(!rtdb_format::ipc::inspect_file(&mut Cursor::new(bytes.as_ref()))?.uncompressed);
                Ok(bytes)
            };
            let data = WholeInput(compress(&page)?);
            let metadata_store: Arc<dyn ObjectStore> = Arc::new(WholeInput(compress(&metadata_page)?));
            let metadata_len = metadata_store.head(&key).await?.size as usize;
            let data_budget = memory.scope_with_limit(data.0.len());
            let metadata_budget = memory.scope_with_limit(metadata_len);
            let data_spill = directory.path().join("primary.arrow");
            let metadata_spill = directory.path().join("metadata.arrow");

            let input = PrimaryData::stored(&data, &key, None, data_spill.clone(), data.0.len() as u64,
                &memory, &data_budget, &cancellation).await?;
            let mut primary = input.read(&memory, &cancellation, Ok)?;
            let batch = read_page(&mut primary.reader, 0, &memory)?;
            let metadata = open_metadata(&metadata_store, &key, None, &metadata_spill, metadata_len as u64,
                &memory, &metadata_budget, &cancellation, None).await?;
            let tasks = planner::plan(std::slice::from_ref(&metadata), &[])?;
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].pages[0].page, 0);
            assert_eq!(batch.batch(), &page);
            assert!(!data_spill.exists());
            assert!(!metadata_spill.exists());
            assert_eq!(data_budget.used_bytes(), data.0.len());
            drop((batch, primary, metadata));
            assert_eq!(memory.used_bytes(), 0);
        }
        Ok(())
    }

    fn page(events: &[StoredEvent]) -> Vec<PageEvent> { EventBatch::new(build_event_batch(events, None, None).unwrap()).unwrap().page_events().unwrap() }

    #[test]
    fn only_the_revoked_groups_version_of_a_key_is_written_as_a_delete() {
        let fields = StructFields::from([(rtdb_index::visibility::CUSTODY_GROUP_COLUMN.into(), LogicalType::Scalar(rtdb_types::ScalarType::Binary))]);
        let event = |system_from, group: [u8; 16]| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
            system_from: Timestamp(system_from), valid_time: Interval::from_micros(10, 20).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                (rtdb_index::visibility::CUSTODY_GROUP_COLUMN.into(), rtdb_types::Value::Binary(group.to_vec())),
            ])),
            recency: None,
        };
        let events = EventBatch::new(build_event_batch(&[event(100, [5; 16]), event(200, [6; 16])], Some(fields), None).unwrap())
            .unwrap().page_events().unwrap();
        let revoked = [[5; 16]].into();
        assert!(revoked_custody(&events[0], &revoked).unwrap());
        assert!(!revoked_custody(&events[1], &revoked).unwrap(), "another group's version of the same key is kept");
        assert!(!revoked_custody(&events[0], &Default::default()).unwrap());
    }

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

    fn spill(path: PathBuf, schema: OutputSchema, config: &MergeConfig, memory: &Arc<MemoryBudget>) -> MergeOutput {
        let mut spill = MergeOutput::pending(path, None, &[], schema);
        spill.start_spill(config, memory, &CancellationToken::new()).unwrap();
        spill
    }

    #[test]
    fn topology_pages_keep_original_positions_and_positionless_readmission() {
        let memory = MemoryBudget::new(1 << 24);
        let id = rtdb_types::EntityId::Uuid([1; 16]);
        let record = StructFields::from([("_id".into(), id.as_value())]);
        let put = Some(Arc::new(StructFields::from([("_id".into(), id.as_value().logical_type())])));
        let schema = OutputSchema {
            put, iid_encoding: None, recency: false, keyed: false, topology: true,
            include_origins: false, include_positions: false, redacted_leg: false,
        };
        for position in [0, 7] {
            let stored = StoredEvent {
                position: None, origin: None, commit_position: position, entity_key: None,
                iid: rtdb_types::IidKey::for_tests().table(&TableRef::new("public", "docs")).of(&id), system_from: Timestamp(10), valid_time: Interval::ALL,
                operation: StoredOperation::Put(record.clone()), recency: None,
            };
            let input = EventBatch::new(build_event_batch(&[stored], schema.put.as_deref().cloned(), None).unwrap()).unwrap();
            let batch = schema.batch(&input.page_events().unwrap(), &memory).unwrap();
            assert_eq!(batch.batch().schema(), schema.schema().unwrap());
            let view = EventBatch::new(batch.batch().clone()).unwrap();
            assert_eq!(view.header(0).unwrap().commit_position, position);
        }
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
        use rtdb_types::{EventOrigin, EventPosition, TimeUnit, TxId, kernel::Pos};

        let directory = tempfile::tempdir().unwrap();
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
            iid_encoding: None, recency: false, keyed: true, topology: false,
            include_origins: true, include_positions: true, redacted_leg: true,
        };
        let rows = [
            StoredOperation::Put(StructFields::from([("text".into(), Value::Utf8("a".into())), ("number".into(), Value::F64(-0.0))])),
            StoredOperation::Put(StructFields::from([("text".into(), Value::Null), ("number".into(), Value::F64(1.0))])),
            StoredOperation::Redacted,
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
                entity_key: Some(Arc::from([row as u8].as_slice())), commit_position: row as u32 + 1,
                origin: (row >= 2).then(|| EventOrigin::at([1; 16], row as u64, Pos(1))),
                position: Some(EventPosition { transaction: TxId(1), ordinal: row as u64 }), recency: None, operation,
            }
        }).collect::<Vec<_>>();
        let input = EventBatch::new(build_event_batch(&rows, schema.put.as_deref().cloned(), None).unwrap()).unwrap();
        let events = input.page_events().unwrap();
        assert!(schema.supports_retention());
        for (name, tasks, lengths) in [
            ("single", vec![(0..3, vec![0])], vec![3]),
            ("multiple", vec![(0..2, vec![0, 0]), (2..3, vec![0, 1]), (3..5, vec![1])], vec![3, 2]),
        ] {
            let directory = directory.path().join(name);
            std::fs::create_dir(&directory).unwrap();
            let mut retained = MergeOutput::pending(directory.join("retained-spill.arrow"), None, &[], schema.clone());
            let mut spilled = spill(directory.join("spill.arrow"), schema.clone(), &config, &memory);
            for output in [&mut retained, &mut spilled] {
                for (rows, path) in &tasks {
                    output.write(&events[rows.clone()], path.clone(), &config, &memory, &cancellation).unwrap();
                }
                output.finish(&config, &memory, &cancellation).unwrap();
            }
            assert!(matches!(&retained.pages, MergePages::Retained(pages) if pages.batches.len() == tasks.len()));
            assert!(!retained.path.exists());
            assert!(matches!(spilled.pages, MergePages::Spilled));

            let normalize = |output: &mut MergeOutput, name| {
                let data = directory.join(format!("{name}.arrow"));
                let meta = directory.join(format!("{name}.meta.arrow"));
                output.normalize(&config, &memory, &data, &meta, &cancellation).unwrap();
                (Arc::<[u8]>::from(std::fs::read(data).unwrap()), MetadataFile::read_reader(File::open(meta).unwrap()).unwrap())
            };
            let (retained_data, retained_meta) = normalize(&mut retained, "retained");
            let (spilled_data, spilled_meta) = normalize(&mut spilled, "spilled");
            assert_eq!(decoded_compaction_pages(Arc::clone(&retained_data)), decoded_compaction_pages(spilled_data));
            assert_decoded_metadata_eq(&retained_meta, &spilled_meta);
            assert!(!retained.path.exists());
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
            drop(retained);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn retained_historical_subtries_match_spill_with_iid_runs_and_recency_cells() {
        use arrow_array::{RunArray, types::Int32Type};
        use rtdb_format::metadata::MetadataNode;

        const SIX_HOURS: i64 = 6 * 3_600_000_000;
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(32 << 20);
        let cancellation = CancellationToken::new();
        let date = CivilDate::from_ymd(1970, 1, 5).unwrap();
        let mut previous_layout = None;
        for recency in [false, true] {
            let directory = directory.path().join(recency.to_string());
            std::fs::create_dir(&directory).unwrap();
            let config = MergeConfig { page_size: if recency { 4 } else { 8 }, ..Default::default() };
            let schema = OutputSchema {
                put: None, iid_encoding: Some(RunEndWidth::I32), recency, keyed: false, topology: false,
                include_origins: false, include_positions: false, redacted_leg: false,
            };
            assert!(schema.supports_retention());
            let mut retained = MergeOutput::pending(directory.join("retained-spill.arrow"), Some(date), &[1], schema.clone());
            let mut spilled = MergeOutput::pending(directory.join("spill.arrow"), Some(date), &[1], schema);
            spilled.start_spill(&config, &memory, &cancellation).unwrap();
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
            let normalize = |output: &mut MergeOutput, name| {
                output.finish(&config, &memory, &cancellation).unwrap();
                let data = directory.join(format!("{name}.arrow"));
                let meta = directory.join(format!("{name}.meta.arrow"));
                output.normalize(&config, &memory, &data, &meta, &cancellation).unwrap();
                (Arc::<[u8]>::from(std::fs::read(data).unwrap()), MetadataFile::read_reader(File::open(meta).unwrap()).unwrap())
            };
            let (data, meta) = normalize(&mut retained, "retained");
            let (spilled_data, spilled_meta) = normalize(&mut spilled, "spilled");
            let decoded = decoded_compaction_pages(Arc::clone(&data));
            assert_eq!(decoded, decoded_compaction_pages(spilled_data));
            assert_decoded_metadata_eq(&meta, &spilled_meta);
            assert!(!retained.path.exists());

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
            drop(retained);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn flat_compaction_pages_over_the_aggregate_retention_cap_spill_in_task_order() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(64 << 20);
        let config = MergeConfig::default();
        let cancellation = CancellationToken::new();
        let schema = OutputSchema {
            put: Some(Arc::new(StructFields::from([("blob".into(), LogicalType::Scalar(ScalarType::Binary))]))),
            iid_encoding: None, recency: false, keyed: false, topology: false,
            include_origins: false, include_positions: false, redacted_leg: false,
        };
        assert!(schema.supports_retention());
        for (name, count, bytes) in [("single", 1, RETAINED_MERGE_BYTES + 1), ("multiple", 2, RETAINED_MERGE_BYTES / 2 + 1)] {
            let mut output = MergeOutput::pending(directory.path().join(format!("{name}.arrow")), None, &[], schema.clone());
            let events = (0..count).map(|index| StoredEvent {
                iid: Iid([64 * index as u8; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
                entity_key: None, commit_position: 0, origin: None, position: None, recency: None,
                operation: StoredOperation::Put(StructFields::from([("blob".into(), Value::Binary(vec![index as u8; bytes]))])),
            }).collect::<Vec<_>>();
            for (index, event) in events.iter().enumerate() {
                let input = EventBatch::new(build_event_batch(std::slice::from_ref(event), schema.put.as_deref().cloned(), None).unwrap()).unwrap();
                output.write(&input.page_events().unwrap(), vec![index as u8], &config, &memory, &cancellation).unwrap();
                assert_eq!(output.path.exists(), index + 1 == count);
            }
            output.finish(&config, &memory, &cancellation).unwrap();
            assert!(matches!(output.pages, MergePages::Spilled));
            assert_eq!(memory.used_bytes(), 0);
            let (mut reader, _reservation) = open_input(File::open(&output.path).unwrap(), &memory).unwrap();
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
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(8 << 20);
        let config = MergeConfig { page_size: 1, ..Default::default() };
        let cancellation = CancellationToken::new();
        let schema = OutputSchema {
            put: None, iid_encoding: None, recency: false, keyed: false, topology: false,
            include_origins: false, include_positions: false, redacted_leg: false,
        };
        let events = [0, 64].map(|bucket| StoredEvent {
            iid: Iid([bucket; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            entity_key: None, commit_position: 0, origin: None, position: None, recency: None,
            operation: StoredOperation::Delete,
        });
        let mut output = MergeOutput::pending(directory.path().join("spill.arrow"), None, &[], schema);
        for (index, event) in events.iter().enumerate() {
            output.write(&page(std::slice::from_ref(event)), vec![index as u8], &config, &memory, &cancellation).unwrap();
        }
        output.finish(&config, &memory, &cancellation).unwrap();
        assert!(matches!(&output.pages, MergePages::Retained(pages) if pages.batches.len() == 2));

        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let meta = directory.path().join("meta.arrow");
        let data = directory.path().join("cancelled.arrow");
        assert_eq!(output.normalize(&config, &memory, &data, &meta, &cancelled).unwrap_err().code, crate::closed().code);
        assert!(!data.exists());
        assert!(!meta.exists());

        let limited = MergeConfig { temporary_byte_limit: disk_usage(directory.path()).unwrap() + 1, ..config };
        let data = directory.path().join("limited.arrow");
        let error = output.normalize(&limited, &memory, &data, &meta, &CancellationToken::new()).unwrap_err();
        assert!(error.message.unwrap().contains("Arrow output byte limit exceeded"));
        assert!(disk_usage(directory.path()).unwrap() <= limited.temporary_byte_limit);
        assert!(!meta.exists());
        assert!(!output.path.exists());
        drop(output);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn normalization_streams_metadata_under_the_job_disk_limit() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(8 << 20);
        let config = MergeConfig::default();
        let cancellation = CancellationToken::new();
        let schema = OutputSchema {
            put: None, iid_encoding: None, recency: false, keyed: false, topology: false,
            include_origins: false, include_positions: false, redacted_leg: false,
        };
        let events = [StoredEvent {
            iid: Iid([1; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            entity_key: None, commit_position: 0, origin: None, position: None, recency: None,
            operation: StoredOperation::Delete,
        }];
        let mut output = MergeOutput::pending(directory.path().join("spill.arrow"), None, &[], schema);
        output.write(&page(&events), vec![], &config, &memory, &cancellation).unwrap();
        output.finish(&config, &memory, &cancellation).unwrap();

        let data = directory.path().join("data.arrow");
        let meta = directory.path().join("meta.arrow");
        let (data_size, _, _) = output.normalize(&config, &memory, &data, &meta, &cancellation).unwrap();
        let expected = std::fs::read(&meta).unwrap();
        remove_temporary_file(&data).unwrap();
        remove_temporary_file(&meta).unwrap();

        let exact = data_size + expected.len() as u64;
        let limited = MergeConfig { temporary_byte_limit: exact - 1, ..config.clone() };
        let error = output.normalize(&limited, &memory, &data, &meta, &cancellation).unwrap_err();
        assert_eq!(error.message.as_deref(), Some("Compaction temporary disk budget exceeded"));
        assert!(!meta.exists());
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
        assert_eq!(disk_usage(directory.path()).unwrap(), data_size);
        remove_temporary_file(&data).unwrap();

        let limited = MergeConfig { temporary_byte_limit: exact, ..config };
        output.normalize(&limited, &memory, &data, &meta, &cancellation).unwrap();
        assert_eq!(std::fs::read(&meta).unwrap(), expected);
        assert_eq!(disk_usage(directory.path()).unwrap(), exact);
        drop(output);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn normalization_reuses_a_spill_page_with_nullable_union_components() {
        use rtdb_types::{ListKind, ScalarType, Value};

        let directory = tempfile::tempdir().unwrap();
        let data = directory.path().join("data.arrow");
        let meta = directory.path().join("meta.arrow");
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
        let schema = OutputSchema { put: fields.clone().map(Arc::new), iid_encoding: None, recency: false, keyed: false, topology: false, include_origins: false, include_positions: false, redacted_leg: false };
        assert!(!schema.supports_retention());
        let mut spill = spill(directory.path().join("spill.arrow"), schema, &config, &memory);
        spill.write(&input.page_events().unwrap(), vec![], &config, &memory, &cancellation).unwrap();
        spill.finish(&config, &memory, &cancellation).unwrap();

        let expected = rtdb_format::data::copy_event_batch_with_recency(&events, fields.clone(), None, false).unwrap();
        let (mut reader, _reservation) = open_input(File::open(&spill.path).unwrap(), &memory).unwrap();
        let decoded = read_page(&mut reader, 0, &memory).unwrap();
        assert_ne!(decoded.batch().schema(), expected.schema());
        let restored = rtdb_format::ipc::restore_spill_page_schema(decoded.batch(), expected.schema_ref()).unwrap().unwrap();
        let components = |batch: &arrow_array::RecordBatch| {
            use arrow_array::cast::AsArray;
            let op = batch.column_by_name("op").unwrap().as_union();
            let put = op.child(op.type_id(0)).as_struct();
            let values = put.column(0).as_fixed_size_list().values().as_union();
            values.child(values.type_id(0)).to_data().buffers()[0].as_ptr()
        };
        assert_eq!(components(decoded.batch()), components(&restored));
        let reference = directory.path().join("rebuilt.arrow");
        let mut writer = ArrowFileWriter::new(create_file(&reference).unwrap(), expected.schema_ref()).unwrap();
        writer.write_event_page(&expected, &memory).unwrap();
        writer.finish().unwrap();
        let mut metadata = rtdb_format::metadata::MetadataBuilder::new(false, true);
        metadata.write_leaf(&expected).unwrap();
        let (metadata, _) = metadata.finish().unwrap();

        layout::normalize(&spill, &config, &memory, &data, &meta, &CancellationToken::new()).unwrap();
        assert_eq!(decoded_compaction_pages(std::fs::read(data).unwrap().into()),
            decoded_compaction_pages(std::fs::read(&reference).unwrap().into()));
        let reference_pages = rtdb_format::page_directory::PageDirectory::capture(&mut File::open(reference).unwrap(), &memory).unwrap();
        let reference_metadata = metadata.write_run_index(&reference_pages, Vec::new()).unwrap().0;
        let reference_metadata = MetadataFile::read(reference_metadata.into()).unwrap();
        let output_metadata = MetadataFile::read_reader(File::open(meta).unwrap()).unwrap();
        assert_decoded_metadata_eq(&output_metadata, &reference_metadata);
    }

    #[test]
    fn normalization_splits_and_coalesces_spill_ranges_without_changing_events() {
        use rtdb_types::{ScalarType, Value};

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
        let output_schema = OutputSchema { put: fields.clone().map(Arc::new), iid_encoding: None, recency: false, keyed: false, topology: false, include_origins: false, include_positions: false, redacted_leg: false };
        let schema = output_schema.schema().unwrap();
        for (name, page_size) in [("split", 2), ("coalesce", 4)] {
            let directory = directory.path().join(name);
            std::fs::create_dir(&directory).unwrap();
            let config = MergeConfig { page_size, ..Default::default() };
            let data = directory.join("data.arrow");
            let meta = directory.join("meta.arrow");
            let mut spill = spill(directory.join("spill.arrow"), output_schema.clone(), &config, &memory);
            let events_in = |events: &[StoredEvent]| {
                EventBatch::new(build_event_batch(events, fields.clone(), None).unwrap()).unwrap().page_events().unwrap()
            };
            if name == "split" {
                spill.write(&events_in(&events), vec![], &config, &memory, &cancellation).unwrap();
            } else {
                spill.write(&events_in(&events[..2]), vec![0], &config, &memory, &cancellation).unwrap();
                spill.write(&events_in(&events[2..]), vec![2], &config, &memory, &cancellation).unwrap();
            }
            spill.finish(&config, &memory, &cancellation).unwrap();

            let (mut reader, _reservation) = open_input(File::open(&spill.path).unwrap(), &memory).unwrap();
            let pages = (0..spill.leaves.len()).map(|page| {
                let decoded = read_page(&mut reader, page, &memory).unwrap();
                EventBatch::new(decoded.batch().clone()).unwrap()
            }).collect::<Vec<_>>();
            let ranges = if name == "split" { vec![(&pages[0], 2..4)] } else { vec![(&pages[0], 0..2), (&pages[1], 0..2)] };
            assert!(rtdb_format::data::copy_spill_event_ranges(&ranges, &memory).unwrap().is_some());

            let reference = directory.join("rebuilt.arrow");
            let mut writer = ArrowFileWriter::new(create_file(&reference).unwrap(), &schema).unwrap();
            let mut metadata = rtdb_format::metadata::MetadataBuilder::new(false, true);
            let mut leaves = Vec::new();
            for events in events.chunks(page_size) {
                let batch = rtdb_format::data::copy_event_batch_with_recency(events, fields.clone(), None, false).unwrap();
                leaves.push(metadata.write_leaf(&batch).unwrap());
                writer.write_event_page(&batch, &memory).unwrap();
            }
            if name == "split" { metadata.write_iid_branch([Some(leaves[0]), None, Some(leaves[1]), None]).unwrap(); }
            let (metadata, _) = metadata.finish().unwrap();
            writer.finish().unwrap();

            layout::normalize(&spill, &config, &memory, &data, &meta, &CancellationToken::new()).unwrap();
            assert_eq!(decoded_compaction_pages(std::fs::read(data).unwrap().into()),
                decoded_compaction_pages(std::fs::read(&reference).unwrap().into()));
            let reference_pages = rtdb_format::page_directory::PageDirectory::capture(&mut File::open(reference).unwrap(), &memory).unwrap();
            let reference_metadata = metadata.write_run_index(&reference_pages, Vec::new()).unwrap().0;
            let reference_metadata = MetadataFile::read(reference_metadata.into()).unwrap();
            let output_metadata = MetadataFile::read_reader(File::open(meta).unwrap()).unwrap();
            assert_decoded_metadata_eq(&output_metadata, &reference_metadata);
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn normalization_retains_governed_event_keys_and_positions_in_the_output_file() {
        let directory = tempfile::tempdir().unwrap();
        let spill_path = directory.path().join("merge.arrow");
        let data = directory.path().join("data.arrow");
        let metadata = directory.path().join("meta.arrow");
        let memory = MemoryBudget::new(1 << 22);
        let config = MergeConfig::default();
        let cancellation = CancellationToken::new();
        let events = [(b"world-a".as_slice(), 2), (b"world-b".as_slice(), 1)].map(|(key, commit_position)| StoredEvent { position: None,
            origin: None,
            commit_position,
            entity_key: Some(Arc::from(key)), iid: Iid([1; 16]), system_from: Timestamp(100),
            valid_time: Interval::ALL, operation: StoredOperation::Delete, recency: None,
        });
        let schema = OutputSchema { put: None, iid_encoding: None, recency: false, keyed: true, topology: false, include_origins: false, include_positions: false, redacted_leg: false };
        let mut spill = spill(spill_path, schema, &config, &memory);
        spill.write(&page(&events), vec![], &config, &memory, &cancellation).unwrap();
        spill.finish(&config, &memory, &cancellation).unwrap();
        layout::normalize(&spill, &config, &memory, &data, &metadata, &CancellationToken::new()).unwrap();
        let (mut reader, _reservation) = open_input(File::open(data).unwrap(), &memory).unwrap();
        let batch = EventBatch::new(read_page(&mut reader, 0, &memory).unwrap().batch().clone()).unwrap();
        assert_eq!(batch.entity_key(0).unwrap(), Some(b"world-a".as_slice()));
        assert_eq!(batch.entity_key(1).unwrap(), Some(b"world-b".as_slice()));
        assert_eq!(batch.header(0).unwrap().commit_position, 2);
        assert_eq!(batch.header(1).unwrap().commit_position, 1);
    }

    #[test]
    fn same_time_compaction_keeps_fully_superseded_landing_assertions_until_erasure() {
        let memory = MemoryBudget::new(1 << 20);
        let page = |events: &[StoredEvent]| {
            let fields = StructFields::from([("payload".into(), LogicalType::Scalar(rtdb_types::ScalarType::Utf8))]);
            EventBatch::new(build_event_batch(events, Some(fields), None).unwrap()).unwrap().page_events().unwrap()
        };
        let assertions = [2, 1].map(|commit_position| StoredEvent { position: None,
            origin: None,
            commit_position,
            entity_key: Some(Arc::from(b"entity".as_slice())),
            iid: Iid([1; 16]),
            system_from: Timestamp(100),
            valid_time: Interval::from_micros(10, 20).unwrap(),
            operation: if commit_position == 2 {
                StoredOperation::Put(StructFields::from([("payload".into(), rtdb_types::Value::Utf8("erase me".into()))]))
            } else {
                StoredOperation::Delete
            },
            recency: None,
        });
        let (surviving, _charges) = resolve_same_time(&page(&assertions), &memory).unwrap();
        assert_eq!(
            surviving.iter().map(EncodedEvent::header).collect::<Vec<_>>(),
            assertions.iter().map(StoredEvent::header).collect::<Vec<_>>(),
        );
        let erased = StoredEvent { position: None,
            origin: None,
            system_from: Timestamp(101),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Erase,
            ..assertions[0].clone()
        };
        let erased_header = erased.header();
        let [later, earlier] = assertions;
        let colliding = StoredEvent { position: None,
            origin: None,
            entity_key: Some(Arc::from(b"colliding-entity".as_slice())),
            system_from: Timestamp(99),
            ..earlier.clone()
        };
        let colliding_header = colliding.header();
        let (surviving, _charges) = resolve_same_time(&page(&[erased, later, earlier, colliding]), &memory).unwrap();
        assert_eq!(surviving.iter().map(EncodedEvent::header).collect::<Vec<_>>(), [erased_header, colliding_header]);
    }

    #[test]
    fn compaction_keeps_redacted_extent_and_origin_and_preserves_older_history() {
        use rtdb_types::{EventOrigin, kernel::Pos};

        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(1 << 22);
        let config = MergeConfig::default();
        let cancellation = CancellationToken::new();
        let id = rtdb_types::EntityId::Integer(1);
        let redacted = StoredEvent { position: None,
            origin: Some(EventOrigin::at([1; 16], 2, Pos(1))),
            entity_key: Some(id.handle_bytes().into()),
            iid: rtdb_types::IidKey::for_tests().table(&TableRef::new("public", "docs")).of(&id),
            commit_position: 2,
            system_from: Timestamp(100),
            valid_time: Interval::from_micros(10, 20).unwrap(),
            operation: StoredOperation::Redacted,
            recency: None,
        };
        let earlier = StoredEvent { position: None,
            origin: Some(EventOrigin::at([1; 16], 1, Pos(1))),
            commit_position: 1,
            valid_time: Interval::ALL,
            operation: StoredOperation::Delete,
            ..redacted.clone()
        };
        let (normalized, _charges) = resolve_same_time(&page(&[redacted.clone(), earlier.clone()]), &memory).unwrap();
        assert_eq!(normalized.iter().map(EncodedEvent::header).collect::<Vec<_>>(), [redacted.header(), earlier.header()]);
        let schema = OutputSchema { put: None, iid_encoding: None, recency: false, keyed: true, topology: false, include_origins: true, include_positions: false, redacted_leg: true };
        let mut spill = spill(directory.path().join("merge.arrow"), schema, &config, &memory);
        spill.write(&normalized[..1], vec![], &config, &memory, &cancellation).unwrap();
        spill.write(&normalized[1..], vec![], &config, &memory, &cancellation).unwrap();
        spill.finish(&config, &memory, &cancellation).unwrap();
        let (mut reader, _reservation) = open_input(File::open(spill.path).unwrap(), &memory).unwrap();
        for (index, expected) in [redacted, earlier].into_iter().enumerate() {
            let batch = read_page(&mut reader, index, &memory).unwrap();
            let events = EventBatch::new(batch.batch().clone()).unwrap();
            assert_eq!(events.read_event(0).unwrap(), expected);
        }
    }

    #[test]
    fn compaction_retains_the_ordered_prefix_at_a_tied_sql_time() {
        use rtdb_types::{EventPosition, LogicalType, ScalarType, TxId, Value};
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
        let fields = StructFields::from([("value".into(), LogicalType::Scalar(rtdb_types::ScalarType::I64))]);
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
        let fields = StructFields::from([("payload".into(), LogicalType::Scalar(rtdb_types::ScalarType::Binary))]);
        let input = build_event_batch(&[StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([1; 16]), system_from: Timestamp(100), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("payload".into(), rtdb_types::Value::Binary(vec![7; 1 << 20]))])),
        }], Some(fields), None).unwrap();
        let file = tempfile::tempfile().unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let mut writer = ArrowFileWriter::new_reserved(file, input.schema_ref(), &memory).unwrap();
        let position = writer.bytes_written();
        let before = memory.used_bytes();

        let error = writer.write_event_page(&input, &memory).unwrap_err();

        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        assert_eq!(writer.bytes_written(), position);
        assert_eq!(memory.used_bytes(), before);
    }

    fn merge_event_headers<R>(
        streams: &[Vec<rtdb_trie::EventRow<R>>],
    ) -> Option<Vec<&rtdb_trie::EventRow<R>>> {
        let key = |(stream, row): row_heap::Head| {
            compact::key::row_key(streams[stream][row].header, stream, row, stream)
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
        let event = |entity, system, source| rtdb_trie::EventRow {
            header: rtdb_types::EventHeader {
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
        use rtdb_index::{PartitionState, StoredOperation, TransactionBuffer};
        use rtdb_temporal::HistoryResolver;
        use rtdb_types::{EntityId, TemporalBounds, TransactionKey, TxId, Value};

        let table = TableRef::new("public", "docs");
        let document = |value| {
            StructFields::from([
                ("_id".into(), Value::I64(1)),
                ("v".into(), Value::I64(value)),
            ])
        };
        let state = PartitionState::empty(rtdb_trie::TrieConfig::default(), rtdb_types::IidKey::for_tests()).unwrap();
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
        use rtdb_types::{ScalarType, Value};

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
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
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
