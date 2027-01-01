use std::{io::{Cursor, Read, Seek, SeekFrom, Write}, ops::Range, sync::Arc};

use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_blob::read_reservation::{ReadReservation, RetainedBytes};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_catalog::{ForkCap, io::open_event_input};
use rtdb_format::{EventFile, detect_format, event::EventPositionLayout, ipc::{ArrowFile, PageDecoder}, metadata::{MetadataFile, OpenedPointDirectory, require_leaf_per_page}, page_directory::PageDirectory, parquet::ParquetEventFile, run_index::RunIndexRef};
use rtdb_format_keys::{DataFormat, table_keys::TrieKey};
use rtdb_ipc::inspect_file_reserved;
use rtdb_scratch::{ScratchFile as SpilledFile, ScratchRegion as SpillRegion};
use rtdb_store::{ExpectedObject, ObjectRead};
use rtdb_unit_store::{input_io::{download_to, read_input_bytes, try_reserve_input_read}, unit_store::{CacheHint, UnitStore}};
use rtdb_value::error::Result;
use bijection_effects::{Monotonic, Task};
use tokio_util::sync::CancellationToken;

use rtdb_file_rewrite::HeldUnits;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod input_step;
pub(super) use input_step::INPUT_WINDOW_BYTES;

/// One input as the merge reads it; `cap` is the fork cap of a fork ancestor's file, [`crate::CompactionInput::cap`].
pub(super) struct InputSegment {
    pub(super) name: rtdb_storage_encoding::object::ObjectName,
    pub(super) data_key: ObjectKey,
    pub(super) key: TrieKey,
    pub(super) data: PrimaryReader,
    pub(super) cap: Option<ForkCap>,
    pub(super) data_digest: [u8; 32],
    /// The rows the file records that it holds.
    pub(super) rows: Option<u64>,
    pub(super) units: HeldUnits,
    /// The file by its first row with a cell that no reader decodes, once the merge has met one and goes on.
    pub(super) unread: Option<crate::UnaccountedFile>,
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
        Err(error) if error.is_memory_exhausted() => Ok(None),
        Err(error) => Err(error),
    }
}

/// Opens an input's metadata object, whose bytes hash to the digest `sealed` records before anything is read from them.
pub(crate) async fn open_metadata(
    store: &UnitStore, key: &ObjectKey, sealed: &ExpectedObject, spill: &Arc<SpillRegion>, size: u64,
    memory: &Arc<MemoryBudget>, retained_memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    publication: Option<(RunIndexRef, u64)>,
) -> Result<InputMetadata> {
    crate::unless_closed(cancellation)?;
    if let Some(count) = input_step::retained_size(size, retained_memory.limit_bytes())
        && let Some(reservation) = try_reserve_input_read(store, key, count, retained_memory, memory)?
    {
        let bytes = read_input_bytes(store, key, 0, reservation, Some(sealed), cancellation).await?;
        match open_retained_metadata(bytes, key, spill, memory, cancellation, publication)? {
            RetainedMetadata::Opened(metadata) => Ok(metadata),
            RetainedMetadata::Spilled(file, inspected) => open_spilled_metadata(file, inspected, key, memory, cancellation, None),
        }
    } else {
        let file = download_spill(store, memory, key, Some(sealed), spill, size, cancellation).await?;
        open_spilled_metadata(file, None, key, memory, cancellation, publication)
    }
}

/// What became of a metadata object that was read whole.
enum RetainedMetadata {
    Opened(InputMetadata),
    /// It did not fit in memory beside its bytes. It is no run metadata, and its layout is known where memory let it be read.
    Spilled(SpilledFile, Option<rtdb_ipc::FileLayout>),
}

/// Whether a metadata object holds a run index: its publication says so, or its first bytes do.
fn is_run_metadata(publication: &Option<(RunIndexRef, u64)>, file: &mut (impl Read + Seek)) -> Result<bool> {
    Ok(publication.is_some() || MetadataFile::has_point_prefix(file)?)
}

fn open_retained_metadata(
    bytes: RetainedBytes, key: &ObjectKey, spill: &Arc<SpillRegion>, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    publication: Option<(RunIndexRef, u64)>,
) -> Result<RetainedMetadata> {
    let mut cursor = Cursor::new(bytes.as_slice());
    if is_run_metadata(&publication, &mut cursor)? {
        return open_run_metadata(Cursor::new(InputBytes(bytes)), memory, publication).map(RetainedMetadata::Opened);
    }
    let inspected = match if_memory_available(inspect_file_reserved(&mut cursor, |bytes| memory.reserve(bytes)))? {
        Some(layout) => {
            if let Some(reservation) = memory.try_reserve(layout.full_allocation_bound()?) {
                crate::unless_closed(cancellation)?;
                let buffer = Bytes::from_owner(InputBytes(bytes)).into();
                let file = ArrowFile::from_inspected_buffer(buffer, None, layout)?;
                return InputMetadata::new(read_nodes(file, key)?, None, reservation, memory).map(RetainedMetadata::Opened);
            }
            Some(layout)
        }
        layout => layout,
    };
    crate::unless_closed(cancellation)?;
    Ok(RetainedMetadata::Spilled(spill_bytes(spill, bytes.as_slice())?, inspected))
}

/// Opens a metadata object from its spill. `inspected` is its layout where that is known already.
fn open_spilled_metadata(
    file: SpilledFile, inspected: Option<rtdb_ipc::FileLayout>, key: &ObjectKey, memory: &Arc<MemoryBudget>,
    cancellation: &CancellationToken, publication: Option<(RunIndexRef, u64)>,
) -> Result<InputMetadata> {
    crate::unless_closed(cancellation)?;
    let mut file = file.open().map_err(crate::invalid)?;
    if is_run_metadata(&publication, &mut file)? {
        return open_run_metadata(file, memory, publication);
    }
    let layout = match inspected {
        Some(layout) => layout,
        None => inspect_file_reserved(&mut file, |bytes| memory.reserve(bytes))?,
    };
    let reservation = memory.reserve(layout.full_allocation_bound()?)?;
    let file = ArrowFile::from_inspected_reader(file, None, layout)?;
    InputMetadata::new(read_nodes(file, key)?, None, reservation, memory)
}

fn read_nodes(file: ArrowFile, key: &ObjectKey) -> Result<MetadataFile> {
    MetadataFile::read_file(file).map_err(|error| error.with_context("key", key.to_string().into()))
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
    /// The file's bytes hashed to the digest its catalog entry records.
    pub(super) published: bool,
}

impl PrimaryReader {
    /// Holds each page of an Arrow input to the digest its published directory records, and refuses an input without one.
    /// What is rewritten from the pages gets digests of its own, so a changed page must stop here.
    ///
    /// A Parquet input has no directory, so it is refused unless its bytes were held to its object's digest.
    /// Either has one metadata leaf for each page. The merge reads the pages that the leaves name, and the input goes away.
    pub(crate) fn hold_to(&mut self, metadata: &InputMetadata, memory: &Arc<MemoryBudget>) -> Result<()> {
        require_leaf_per_page(metadata.file.leaf_count(), self.reader.page_count())?;
        let EventFile::Arrow(file) = &mut self.reader else {
            if self.published { return Ok(()); }
            return Err(crate::invalid("A Parquet input's catalog entry records no digest of its bytes"));
        };
        let (directory, footer) = metadata.pages.as_ref()
            .ok_or_else(|| crate::invalid("An Arrow input's metadata records no page directory"))?;
        file.hold_to(directory, footer, memory)
    }
}

/// One input's data file. `published` says that its bytes hashed to the digest its catalog entry records.
/// A ranged input is an Arrow file, whose pages [`PrimaryReader::hold_to`] checks one by one.
pub(crate) enum PrimaryData {
    Spilled { file: SpilledFile, published: bool },
    Retained { bytes: Bytes, spill: Arc<SpillRegion>, published: bool },
    Ranged(RangedInput),
}

/// The first bytes of a file, by which [`detect_format`] tells an Arrow file.
const ARROW_LEAD_BYTES: u64 = 6;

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

impl InputWindow {
    /// The bytes at `offset`, where they are aligned and `retention` admits the window for as long as they are held.
    fn lend(&mut self, offset: Range<usize>, retention: &Arc<MemoryBudget>) -> Option<Bytes> {
        let bytes = self.bytes.get(offset.clone())?;
        if bytes.as_ptr().align_offset(std::mem::align_of::<u64>()) != 0 { return None; }
        if self.lent.is_none() {
            let charge = retention.try_reserve(self.retained_bytes)?;
            self.lent = Some(Bytes::from_owner(LentWindow { bytes: self.bytes.clone(), _charge: charge }));
        }
        self.lent.as_ref().map(|bytes| bytes.slice(offset))
    }
}

impl RangedInput {
    fn new(
        store: &Arc<UnitStore>, key: &ObjectKey, size: u64, memory: &Arc<MemoryBudget>,
        retention: &Arc<MemoryBudget>, cancellation: &CancellationToken, runtime: &Arc<dyn Monotonic>,
    ) -> Result<Self> {
        let window = usize::try_from(size.min(INPUT_WINDOW_BYTES)).map_err(crate::invalid)?;
        let allocation = store.scan_range_allocation(key, window)?;
        let reusable = memory.reserve(input_step::window_charge(allocation.retained_bytes, window))?;
        let scratch = (allocation.scratch_bytes > 0).then(|| memory.reserve(allocation.scratch_bytes)).transpose()?;
        Ok(Self { store: Arc::clone(store), key: key.clone(), size, position: 0, window: None, reusable,
            retention: Arc::clone(retention), scratch, cancellation: cancellation.clone(),
            runtime: Arc::clone(runtime) })
    }

    fn into_reader(mut self, memory: &Arc<MemoryBudget>) -> Result<PrimaryReader> {
        let layout = inspect_file_reserved(&mut self, |bytes| memory.reserve(bytes))?;
        let opening = memory.reserve(layout.opening_allocation_bound()?)?;
        Ok(PrimaryReader { reader: EventFile::Arrow(self.open(layout)?), _opening: opening, published: false })
    }

    fn open(self, layout: rtdb_ipc::FileLayout) -> Result<ArrowFile> {
        if !input_step::lends_windows(layout.uncompressed, self.retention.limit_bytes()) {
            return ArrowFile::from_inspected_reader(self, None, layout);
        }
        ArrowFile::from_inspected_reader_with_retained_ranges(self, None, layout, Self::lend)
    }

    fn window_at(&mut self, start: u64) -> Result<&mut InputWindow> {
        // Any other window is dropped before the read.
        let window = if let Some(window) = self.window.take().filter(|window| window.start == start) { window } else {
            let count = input_step::window_bytes(self.size, start);
            let retained_bytes = if input_step::is_first_length(count, self.size) {
                self.reusable.bytes()
            } else {
                input_step::window_charge(self.store.scan_range_allocation(&self.key, count)?.retained_bytes, count)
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
            InputWindow { start, bytes: Bytes::from_owner(InputBytes(bytes)), retained_bytes, lent: None }
        };
        Ok(self.window.insert(window))
    }

    fn lend(&mut self, range: Range<u64>) -> Result<Option<Bytes>> {
        let start = input_step::window_start(range.start);
        if !input_step::is_in_window(start, range.end, self.size) { return Ok(None); }
        crate::unless_closed(&self.cancellation)?;
        let offset = input_step::window_offset(start, range.start)..input_step::window_offset(start, range.end);
        let retention = Arc::clone(&self.retention);
        Ok(self.window_at(start)?.lend(offset, &retention))
    }
}

impl Read for RangedInput {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if input_step::reads_nothing(out.is_empty(), self.position, self.size) { return Ok(0); }
        let start = input_step::window_start(self.position);
        let offset = input_step::window_offset(start, self.position);
        let window = self.window_at(start).map_err(std::io::Error::other)?;
        let mut rest = window.bytes.get(offset..).ok_or(std::io::ErrorKind::UnexpectedEof)?;
        let count = rest.read(out)?;
        self.position += count as u64;
        Ok(count)
    }
}

impl Seek for RangedInput {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.position = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(offset) => input_step::seek_from(self.size, offset),
            SeekFrom::Current(offset) => input_step::seek_from(self.position, offset),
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
    store: &UnitStore, memory: &Arc<MemoryBudget>, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>,
    size: u64, cancellation: &CancellationToken,
) -> Result<SpilledFile> {
    spill.check_capacity(size).map_err(crate::invalid)?;
    let mut writer = spill.create().map_err(crate::invalid)?;
    download_to(store, memory, key, sealed, &mut writer, size, cancellation).await?;
    writer.finish().map_err(crate::invalid)
}

pub(crate) fn primary_data_budget(memory: &Arc<MemoryBudget>) -> Arc<MemoryBudget> {
    memory.scope_with_limit(input_step::retained_primary(memory.limit_bytes()))
}

/// Whether `store` keeps the scan ranges of an object and its first bytes are those of an Arrow file.
async fn reads_by_window(store: &Arc<UnitStore>, key: &ObjectKey, size: u64) -> Result<bool> {
    if !store.keeps_scan_ranges(key) { return Ok(false); }
    let lead = store.as_ref().clone().with_cache_hint(CacheHint::Bypass)
        .read_object(key, ObjectRead::Range(0..size.min(ARROW_LEAD_BYTES))).await?;
    Ok(detect_format(&lead) == Some(DataFormat::ArrowIpc))
}

impl PrimaryData {
    pub(crate) async fn stored(
        store: &UnitStore, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Self> {
        if let Some(input) = Self::retained(store, key, sealed, spill, size, memory, retained, cancellation).await? { return Ok(input); }
        let file = download_spill(store, memory, key, sealed, spill, size, cancellation).await?;
        Ok(Self::Spilled { file, published: sealed.is_some() })
    }

    /// Like `stored`, but where `runtime` runs tasks beside its caller, an Arrow input too large to retain is read in windows where
    /// `store` keeps its scan ranges, rather than downloaded to `spill`. A port without an executor never gets a ranged
    /// input, whose reader would block on a fetch nothing else can run. Another input has no digests by page, so it is
    /// downloaded, which holds it to its object's digest.
    pub(crate) async fn cached(
        store: &Arc<UnitStore>, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken, runtime: &Arc<dyn Monotonic>,
    ) -> Result<Self> {
        if let Some(input) = Self::retained(store.as_ref(), key, sealed, spill, size, memory, retained, cancellation).await? { return Ok(input); }
        if runtime.parallel() && reads_by_window(store, key, size).await? {
            return Ok(Self::Ranged(RangedInput::new(store, key, size, memory, retained, cancellation, runtime)?));
        }
        let file = download_spill(store.as_ref(), memory, key, sealed, spill, size, cancellation).await?;
        Ok(Self::Spilled { file, published: sealed.is_some() })
    }

    async fn retained(
        store: &UnitStore, key: &ObjectKey, sealed: Option<&ExpectedObject>, spill: &Arc<SpillRegion>, size: u64,
        memory: &Arc<MemoryBudget>, retained: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        crate::unless_closed(cancellation)?;
        if let Some(count) = input_step::retained_size(size, retained.limit_bytes())
            && let Some(reservation) = try_reserve_input_read(store, key, count, retained, memory)?
        {
            let bytes = read_input_bytes(store, key, 0, reservation, sealed, cancellation).await?;
            return Ok(Some(Self::Retained { bytes: Bytes::from_owner(InputBytes(bytes)), spill: spill.clone(), published: sealed.is_some() }));
        }
        Ok(None)
    }

    /// A retained read may replay its consumer, so that consumer owns all partial work.
    pub(crate) fn read<T>(
        self, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
        mut consume: impl FnMut(PrimaryReader) -> Result<T>,
    ) -> Result<T> {
        crate::unless_closed(cancellation)?;
        let (file, published) = match self {
            Self::Spilled { file, published } => (file, published),
            Self::Ranged(ranged) => return consume(ranged.into_reader(memory)?),
            Self::Retained { bytes, spill, published } => {
                if let Some(value) = read_retained(&bytes, published, memory, &mut consume)? { return Ok(value); }
                crate::unless_closed(cancellation)?;
                (spill_bytes(&spill, &bytes)?, published)
            }
        };
        crate::unless_closed(cancellation)?;
        let (reader, opening) = open_event_input(file.open().map_err(crate::invalid)?, memory)?;
        consume(PrimaryReader { reader, _opening: opening, published })
    }
}

/// Reads a retained file where its bytes lie, or answers nothing where that takes more memory than there is.
fn read_retained<T>(
    bytes: &Bytes, published: bool, memory: &Arc<MemoryBudget>, consume: &mut impl FnMut(PrimaryReader) -> Result<T>,
) -> Result<Option<T>> {
    match detect_format(bytes.as_ref()) {
        Some(DataFormat::Parquet) => read_retained_parquet(bytes, published, memory, consume),
        Some(DataFormat::ArrowIpc) => read_retained_arrow(bytes, published, memory, consume),
        None => Err(rtdb_format::event_file::unknown_format()),
    }
}

fn read_retained_parquet<T>(
    bytes: &Bytes, published: bool, memory: &Arc<MemoryBudget>, consume: &mut impl FnMut(PrimaryReader) -> Result<T>,
) -> Result<Option<T>> {
    let inspected = ParquetEventFile::inspect_reader_reserved(&mut Cursor::new(bytes.as_ref()), |bytes| memory.reserve(bytes));
    let Some((layout, _inspect)) = if_memory_available(inspected)? else { return Ok(None) };
    if_memory_available((|| {
        let opening = memory.reserve(layout.opening_allocation_bound()?)?;
        let reader = EventFile::Parquet(ParquetEventFile::from_bytes(bytes.clone())?);
        consume(PrimaryReader { reader, _opening: opening, published })
    })())
}

fn read_retained_arrow<T>(
    bytes: &Bytes, published: bool, memory: &Arc<MemoryBudget>, consume: &mut impl FnMut(PrimaryReader) -> Result<T>,
) -> Result<Option<T>> {
    let inspected = inspect_file_reserved(&mut Cursor::new(bytes.as_ref()), |bytes| memory.reserve(bytes));
    let Some(layout) = if_memory_available(inspected)? else { return Ok(None) };
    if !input_step::decodes_in_place(layout.dictionary_encoded_bytes) { return Ok(None); }
    if_memory_available((|| {
        let opening = memory.reserve(layout.opening_allocation_bound()?)?;
        let reader = EventFile::Arrow(ArrowFile::from_inspected_buffer(bytes.clone().into(), None, layout)?);
        consume(PrimaryReader { reader, _opening: opening, published })
    })())
}

/// What `rows` events read in place from a page hold beside the page. They point into its buffers, which stay charged to the
/// page's own reservation for as long as an event lives.
pub(super) fn page_events_bound(rows: usize) -> Result<usize> {
    rows.checked_mul(std::mem::size_of::<rtdb_format::event::PageEvent>() + 256).and_then(input_step::with_slack)
        .ok_or_else(|| crate::invalid("Page event allocation overflow"))
}

/// What the rows of `batch` hold when their values are copied out of it.
pub(super) fn decoded_bound(batch: &arrow_array::RecordBatch) -> Result<usize> {
    let mut bytes = input_step::copied_batch(batch.get_array_memory_size()).ok_or_else(|| crate::invalid("Decoded event allocation overflow"))?;
    let mut arrays: Vec<_> = batch.columns().iter().map(|array| array.to_data()).collect();
    while let Some(array) = arrays.pop() {
        bytes = input_step::with_array(bytes, array.len()).ok_or_else(|| crate::invalid("Decoded event allocation overflow"))?;
        arrays.extend(array.child_data().iter().cloned());
    }
    Ok(bytes)
}
