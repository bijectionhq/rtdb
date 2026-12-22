use std::{io::{Cursor, Read, Seek, SeekFrom, Write}, ops::Range, sync::Arc};

use bytes::Bytes;
use rtdb_blob::{key::ObjectKey, read_reservation::{ReadReservation, RetainedBytes}};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_catalog::{ForkCap, io::{open_event_input, open_event_input_with_format}};
use rtdb_format::{
    DataFormat, EventFile, detect_format,
    event::EventPositionLayout,
    event_file::sniff_reader_format,
    ipc::{ArrowFile, PageDecoder, inspect_file_reserved},
    metadata::{MetadataFile, OpenedPointDirectory},
    page_directory::PageDirectory,
    parquet::ParquetEventFile,
    run_index::RunIndexRef,
    table_keys::TrieKey,
};
use rtdb_scratch::{ScratchFile as SpilledFile, ScratchRegion as SpillRegion};
use rtdb_store::ExpectedObject;
use rtdb_unit_store::{artefact_io::{download_to, read_input_bytes, try_reserve_input_read}, unit_store::UnitStore};
use rtdb_value::error::{BusyKind, Kind, Result};
use logkeeper_contract::effects::{Monotonic, Task, run_offloaded};
use tokio_util::sync::CancellationToken;

/// One input as the merge reads it; `cap` is the fork cap of a fork ancestor's file, [`crate::CompactionInput::cap`].
pub(super) struct InputSegment {
    pub(super) name: rtdb_value::object::ObjectName,
    pub(super) key: TrieKey,
    pub(super) data: PrimaryReader,
    pub(super) cap: Option<ForkCap>,
    pub(super) owned: Option<Arc<rtdb_domain::cell::CellMask>>,
    pub(super) data_digest: [u8; 32],
    /// The rows the file records that it holds.
    pub(super) rows: Option<u64>,
}

impl InputSegment {
    pub(super) fn position_layout(&self) -> EventPositionLayout {
        EventPositionLayout::from_schema(&self.data.reader.schema())
    }
}

pub(crate) struct InputMetadata {
    pub(super) file: MetadataFile,
    /// The published directory of the input's Arrow data file, with its decoder. A Parquet file has none.
    pages: Option<(Arc<PageDirectory>, Arc<PageDecoder>)>,
    pub(super) _reservation: Arc<MemoryReservation>,
}

impl InputMetadata {
    fn new(
        file: MetadataFile, point: Option<OpenedPointDirectory>, reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let pages = match point {
            Some(point) => Some((Arc::clone(&point.directory.pages), Arc::clone(&point.directory.decoder))),
            None => file.page_directory(|bytes| memory.reserve(bytes))?
                .map(|(directory, decoder)| (Arc::new(directory), Arc::new(decoder))),
        };
        Ok(Self { file, pages, _reservation: reservation })
    }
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

pub(crate) const RETAINED_INPUT_METADATA_BYTES: usize = 1024 * 1024;

pub(super) fn if_memory_available<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) async fn open_metadata(
    shared: &Arc<UnitStore>, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>, size: u64,
    memory: &Arc<MemoryBudget>, retained_memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    publication: Option<(RunIndexRef, u64)>, runtime: &Arc<dyn Monotonic>,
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
                    return InputMetadata::new(MetadataFile::read_file(file)?, None, reservation, memory);
                }
                Some(layout)
            }
            layout => layout,
        };
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        (spill_bytes(spill, bytes.as_slice())?, inspected)
    } else if runtime.parallel() && store.keeps_scan_ranges(key) {
        let mut ranged = RangedInput::new(shared, key, size, memory, retained_memory, cancellation, runtime)?;
        let memory = Arc::clone(memory);
        return run_offloaded(runtime.as_ref(), move || {
            if publication.is_some() || MetadataFile::has_point_prefix(&mut ranged)? {
                return open_run_metadata(ranged, &memory, publication);
            }
            let layout = inspect_file_reserved(&mut ranged, |bytes| memory.reserve(bytes))?;
            let reservation = memory.reserve(layout.full_allocation_bound()?)?;
            let file = ranged.open(layout)?;
            InputMetadata::new(MetadataFile::read_file(file)?, None, reservation, &memory)
        }).await;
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
    InputMetadata::new(MetadataFile::read_file(file)?, None, reservation, memory)
}

fn open_run_metadata(
    reader: impl Read + Seek + Send + 'static, memory: &Arc<MemoryBudget>, publication: Option<(RunIndexRef, u64)>,
) -> Result<InputMetadata> {
    let opened = MetadataFile::read_reserved(reader, publication.as_ref().map(|(index, length)| (index, *length)), memory)?;
    InputMetadata::new(opened.file, opened.point, opened.reservation, memory)
}

pub(crate) struct PrimaryReader {
    pub(crate) reader: EventFile,
    pub(super) _opening: Arc<MemoryReservation>,
}

impl PrimaryReader {
    /// Holds each page of an Arrow input to the digest its published directory records, and refuses an input without one.
    /// What is rewritten from the pages gets digests of its own, so a changed page must stop here.
    ///
    /// A Parquet input has no directory. One read whole was held to its object's digest, and one read in ranges rests on
    /// each sealed page opening only under its object's name, its place in it and its key.
    pub(crate) fn hold_to(&mut self, metadata: &InputMetadata, memory: &Arc<MemoryBudget>) -> Result<()> {
        let EventFile::Arrow(file) = &mut self.reader else { return Ok(()) };
        let (directory, footer) = metadata.pages.as_ref()
            .ok_or_else(|| crate::invalid("An Arrow input's metadata records no page directory"))?;
        file.hold_to(directory, footer, memory)
    }
}

pub(crate) enum PrimaryData {
    Spilled(SpilledFile),
    Retained { bytes: Bytes, spill: Arc<SpillRegion> },
    Ranged(RangedInput),
}

/// The bytes a ranged input reads in one request, matching the disk cache's default extent.
pub(super) const INPUT_WINDOW_BYTES: u64 = 1024 * 1024;

/// An object read in aligned windows from a store that keeps its scan ranges, so that the store's cache is the input's spill.
/// Holds a reusable read reservation, with separate funding for a window held by a decoded page.
/// Windows are fetched synchronously on the segment compactor's offloaded worker, each by a task the runtime port runs beside it.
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
    runtime: Arc<dyn Monotonic>,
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
        retention: &Arc<MemoryBudget>, cancellation: &CancellationToken, runtime: &Arc<dyn Monotonic>,
    ) -> Result<Self> {
        let window = usize::try_from(size.min(INPUT_WINDOW_BYTES)).map_err(crate::invalid)?;
        let allocation = store.scan_range_allocation(key, window)?;
        let reusable = memory.reserve(allocation.retained_bytes.max(window))?;
        let scratch = (allocation.scratch_bytes > 0).then(|| memory.reserve(allocation.scratch_bytes)).transpose()?;
        Ok(Self { store: Arc::clone(store), key: key.clone(), size, position: 0, window: None, reusable,
            retention: Arc::clone(retention), scratch, cancellation: cancellation.clone(),
            runtime: Arc::clone(runtime) })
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
            // Arrow's seek reader runs on an offloaded thread. Run its asynchronous storage read beside it.
            let (send, receive) = std::sync::mpsc::sync_channel(1);
            let store = Arc::clone(&self.store);
            let key = self.key.clone();
            let cancellation = self.cancellation.clone();
            let read: Task = Box::pin(async move {
                let read = read_input_bytes(&store, &key, start, reservation, None, &cancellation).await;
                let _ = send.send(read);
            });
            let _read = self.runtime.spawn(read)
                .map_err(|_| crate::invalid("A ranged input needs a runtime port that runs tasks beside its reader"))?;
            let bytes = receive.recv().map_err(|_| crate::closed())??;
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

    /// Like `stored`, but where `runtime` runs tasks beside its caller, an input too large to retain is read in windows where
    /// `store` keeps its scan ranges, rather than downloaded to `spill`. A port without an executor never gets a ranged
    /// input, whose reader would block on a fetch nothing else can run.
    pub(crate) async fn cached(
        store: &Arc<UnitStore>, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken, runtime: &Arc<dyn Monotonic>,
    ) -> Result<Self> {
        if let Some(input) = Self::retained(store.as_ref(), key, sealed, spill, size, memory, retained, cancellation).await? { return Ok(input); }
        if runtime.parallel() && store.keeps_scan_ranges(key) {
            return Ok(Self::Ranged(RangedInput::new(store, key, size, memory, retained, cancellation, runtime)?));
        }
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
            Self::Spilled(file) => file,
            Self::Ranged(mut ranged) => {
                match sniff_reader_format(&mut ranged)? {
                    DataFormat::ArrowIpc => {
                        let layout = inspect_file_reserved(&mut ranged, |bytes| memory.reserve(bytes))?;
                        let opening = memory.reserve(layout.opening_allocation_bound()?)?;
                        let reader = EventFile::Arrow(ranged.open(layout)?);
                        return consume(PrimaryReader { reader, _opening: opening });
                    }
                    DataFormat::Parquet => {
                        let (reader, opening) = open_event_input_with_format(ranged, DataFormat::Parquet, memory)?;
                        return consume(PrimaryReader { reader, _opening: opening });
                    }
                }
            }
            Self::Retained { bytes, spill } => {
                match detect_format(bytes.as_ref()) {
                    Some(DataFormat::Parquet) => {
                        let inspected = ParquetEventFile::inspect_reader_reserved(
                            &mut Cursor::new(bytes.as_ref()),
                            |bytes| memory.reserve(bytes),
                        );
                        if let Some((layout, _inspect)) = if_memory_available(inspected)? {
                            let result = (|| {
                                let opening = memory.reserve(layout.opening_allocation_bound()?)?;
                                let reader = EventFile::Parquet(ParquetEventFile::from_bytes(bytes.clone())?);
                                consume(PrimaryReader { reader, _opening: opening })
                            })();
                            if let Some(value) = if_memory_available(result)? { return Ok(value); }
                        }
                    }
                    None => {
                        return Err(crate::invalid("A merge input names no data format (expected ARROW1 or PAR1)"));
                    }
                    Some(DataFormat::ArrowIpc) => {
                        let inspected = inspect_file_reserved(&mut Cursor::new(bytes.as_ref()), |bytes| memory.reserve(bytes));
                        if let Some(layout) = if_memory_available(inspected)?
                            && layout.dictionary_encoded_bytes == 0
                        {
                            let result = (|| {
                                let opening = memory.reserve(layout.opening_allocation_bound()?)?;
                                let reader = EventFile::Arrow(ArrowFile::from_inspected_buffer(bytes.clone().into(), None, layout)?);
                                consume(PrimaryReader { reader, _opening: opening })
                            })();
                            if let Some(value) = if_memory_available(result)? { return Ok(value); }
                        }
                    }
                }
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                spill_bytes(&spill, &bytes)?
            }
        };
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let (reader, opening) = open_event_input(file.open().map_err(crate::invalid)?, memory)?;
        consume(PrimaryReader { reader, _opening: opening })
    }
}

pub(super) fn decoded_bound(batch: &arrow_array::RecordBatch) -> Result<usize> {
    let mut bytes = batch.get_array_memory_size().checked_mul(2).and_then(|bytes| bytes.checked_add(65_536)).ok_or_else(|| crate::invalid("Decoded event allocation overflow"))?;
    let mut arrays: Vec<_> = batch.columns().iter().map(|array| array.to_data()).collect();
    while let Some(array) = arrays.pop() {
        bytes = bytes.checked_add(array.len().checked_mul(256).ok_or_else(|| crate::invalid("Decoded event allocation overflow"))?).ok_or_else(|| crate::invalid("Decoded event allocation overflow"))?;
        arrays.extend(array.child_data().iter().cloned());
    }
    Ok(bytes)
}
