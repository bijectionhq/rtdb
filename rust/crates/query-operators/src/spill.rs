use std::mem::size_of;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::{
    MetadataVersion,
    reader::{StreamDecoder, read_record_batch},
    writer::{CompressionContext, DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteOptions, write_message},
};
use arrow_schema::{ArrowError, DataType, Field as ArrowField, SchemaRef};
use ctr::cipher::{KeyIvInit, StreamCipher, StreamCipherSeek};
use rtdb_columnar::OwnedBatch;
use rtdb_types::{MemoryBudget, MemoryReservation};
use rtdb_format::ipc::RecordSpans;
use rtdb_value::{logical::LogicalType, error::Result};
#[cfg(test)]
use rtdb_value::error::AnomalyKind;
use rtdb_unit_store::spill::{OpenSpill, SpillDirectory, SpillStorage};
use tokio_util::sync::CancellationToken;

use rtdb_query_columnar::{
    Column, ColumnBatch, FragmentBytes, PageSpans, RowExpansion, SelectedColumn, SelectedRows, StoredVector,
    decode_batches, encode_batch, gather_column_cells, nested_layout, size_error, with_borrowed_record,
};
use crate::invalid;

const IPC_ALIGNMENT: usize = 64;

/// How a query's spill files hold their rows on disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SpillSealing {
    /// As written, which is what the reference does.
    Plain,
    /// Encrypted under a key made for each file and held only in the query's memory, for a query reading a store under
    /// local erasure custody: no readable copy of an erased row may outlive the query, and a file a crash leaves behind
    /// is unreadable once the process that held its key has gone.
    Sealed,
}

/// The stream cipher a sealed spill file is encrypted with: positional, so a frame reads back from any offset, and
/// length-preserving, so the spill quota counts the same bytes either way.
type SpillCipher = ctr::Ctr128BE<aes::Aes128>;

/// The key of one sealed spill file; each file has its own, so one counter sequence never encrypts two files.
#[derive(Clone, Copy)]
struct SpillKey([u8; 16]);

impl SpillKey {
    /// The cipher positioned at byte `offset` of the file.
    fn cipher_at(&self, offset: u64) -> std::io::Result<SpillCipher> {
        let mut cipher = SpillCipher::new_from_slices(&self.0, &[0; 16]).map_err(|_| std::io::Error::other("The spill key has the wrong length"))?;
        cipher.try_seek(offset).map_err(|_| keystream_exhausted())?;
        Ok(cipher)
    }
}

fn keystream_exhausted() -> std::io::Error { std::io::Error::other("The spill file exceeds its cipher's keystream") }

/// The bytes one cipher step takes from the caller at a time, encrypted on the stack rather than in a heap buffer.
const SEAL_CHUNK_BYTES: usize = 4 << 10;

/// A spill file as its writer sees it: the bytes it writes reach the disk encrypted when the file has a key.
struct SpillSink { file: Box<dyn Write + Send + Sync>, cipher: Option<(SpillKey, SpillCipher)> }

impl Write for SpillSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let Some((_, cipher)) = &mut self.cipher else { return self.file.write(bytes) };
        let mut chunk = [0; SEAL_CHUNK_BYTES];
        let length = bytes.len().min(SEAL_CHUNK_BYTES);
        chunk[..length].copy_from_slice(&bytes[..length]);
        cipher.try_apply_keystream(&mut chunk[..length]).map_err(|_| keystream_exhausted())?;
        // A partial write would leave the keystream ahead of the file, so the chunk is written whole or not at all.
        self.file.write_all(&chunk[..length])?;
        Ok(length)
    }

    fn flush(&mut self) -> std::io::Result<()> { self.file.flush() }
}

/// A spill file as one of its readers sees it, decrypting what it reads when the file has a key.
struct SpillSource { file: Box<dyn rtdb_unit_store::spill::SpillReader>, cipher: Option<(SpillKey, SpillCipher)> }

impl Read for SpillSource {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let read = self.file.read(bytes)?;
        if let Some((_, cipher)) = &mut self.cipher { cipher.try_apply_keystream(&mut bytes[..read]).map_err(|_| keystream_exhausted())?; }
        Ok(read)
    }
}

impl Seek for SpillSource {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        let offset = self.file.seek(position)?;
        if let Some((key, cipher)) = &mut self.cipher { *cipher = key.cipher_at(offset)?; }
        Ok(offset)
    }
}

/// A query's spill files, in a directory created by the first of them: most queries never spill.
pub struct SpillRegion { storage: &'static dyn SpillStorage, directory: std::sync::OnceLock<Box<dyn SpillDirectory>>, limit: u64, sealing: SpillSealing, retained: AtomicU64, peak: AtomicU64 }
impl SpillRegion {
    pub fn for_storage(limit: u64, sealed: bool, storage: &'static dyn SpillStorage) -> Self {
        let sealing = if sealed { SpillSealing::Sealed } else { SpillSealing::Plain };
        Self { storage, directory: std::sync::OnceLock::new(), limit, sealing, retained: AtomicU64::new(0), peak: AtomicU64::new(0) }
    }
    #[cfg(test)]
    pub fn new(limit: u64) -> Result<Self> { Ok(Self::for_storage(limit, false, &rtdb_unit_store::spill::LocalSpillStorage)) }
    #[cfg(test)]
    pub fn sealed(limit: u64) -> Result<Self> { Ok(Self::for_storage(limit, true, &rtdb_unit_store::spill::LocalSpillStorage)) }
    fn directory(&self) -> Result<&dyn SpillDirectory> {
        if let Some(directory) = self.directory.get() { return Ok(directory.as_ref()); }
        let created = self.storage.directory().map_err(io_error)?;
        Ok(self.directory.get_or_init(|| created).as_ref())
    }
    pub fn retained_bytes(&self) -> u64 { self.retained.load(Ordering::Acquire) }
    pub fn peak_bytes(&self) -> u64 { self.peak.load(Ordering::Relaxed) }
    fn reserve(&self, bytes: u64) -> Result<()> {
        let old = self.retained.fetch_update(Ordering::AcqRel, Ordering::Acquire, |old| old.checked_add(bytes).filter(|next| *next <= self.limit))
            .map_err(|_| spill_limit("Query spill byte limit exceeded"))?;
        self.peak.fetch_max(old + bytes, Ordering::Relaxed);
        Ok(())
    }
    pub fn create(self: &Arc<Self>) -> Result<SpillWriter> {
        let key = match self.sealing { SpillSealing::Plain => None, SpillSealing::Sealed => Some(SpillKey(self.storage.key().map_err(io_error)?)) };
        let OpenSpill { writer: file, file: handle } = self.directory()?.create().map_err(io_error)?;
        let cipher = key.map(|key| key.cipher_at(0).map(|cipher| (key, cipher))).transpose().map_err(io_error)?;
        let sink = SpillSink { file, cipher };
        Ok(SpillWriter { file: BufWriter::with_capacity(WRITER_BUFFER_BYTES, sink), position: 0, retained: Arc::new(SpillFile { handle, key, region: Arc::clone(self), bytes: AtomicU64::new(0) }) })
    }
}

/// The spill quota refusing more bytes: SQLSTATE 53400, which PostgreSQL reports when a query's temporary files
/// exceed `temp_file_limit`.
fn spill_limit(message: &str) -> rtdb_value::error::Anomaly {
    invalid("spill-limit", message).with_kind(rtdb_value::error::AnomalyKind::ConfigurationLimitExceeded)
}

pub struct SpillFile { handle: Box<dyn rtdb_unit_store::spill::SpillFile>, key: Option<SpillKey>, region: Arc<SpillRegion>, bytes: AtomicU64 }
impl Drop for SpillFile {
    fn drop(&mut self) { self.region.retained.fetch_sub(self.bytes.load(Ordering::Relaxed), Ordering::AcqRel); }
}
impl SpillFile {
    pub fn reader(self: &Arc<Self>, memory: Arc<MemoryBudget>, cancellation: [CancellationToken; 2]) -> Result<SpillReader> {
        let file = self.handle.open().map_err(io_error)?;
        let cipher = self.key.map(|key| key.cipher_at(0).map(|cipher| (key, cipher))).transpose().map_err(io_error)?;
        Ok(SpillReader { file: BufReader::new(SpillSource { file, cipher }), retained: Arc::clone(self), memory, cancellation })
    }
}

pub struct SpillWriter { file: BufWriter<SpillSink>, position: u64, retained: Arc<SpillFile> }
impl SpillWriter {
    pub fn position(&mut self) -> Result<u64> { Ok(self.position) }
    pub fn write_frame(&mut self, bytes: &[u8]) -> Result<()> {
        self.write_frame_parts(&[bytes])
    }

    fn write_frame_parts(&mut self, parts: &[&[u8]]) -> Result<()> {
        let overflow = || invalid("row-size", "Spill row size overflow");
        let length = parts.iter().try_fold(0u64, |bytes, part| bytes.checked_add(part.len() as u64).ok_or_else(overflow))?;
        self.write_frame_with(None, length, |file| {
            for part in parts { file.write_all(part).map_err(io_error)?; }
            Ok(())
        })
    }

    fn write_frame_with(
        &mut self, marker: Option<u8>, length: u64, write: impl FnOnce(&mut BufWriter<SpillSink>) -> Result<()>,
    ) -> Result<()> {
        let count = length.checked_add(8 + if marker.is_some() { 9 } else { 0 })
            .ok_or_else(|| invalid("row-size", "Spill row size overflow"))?;
        self.retained.region.reserve(count)?;
        self.retained.bytes.fetch_add(count, Ordering::Relaxed);
        if let Some(marker) = marker {
            self.file.write_all(&1u64.to_le_bytes()).map_err(io_error)?;
            self.file.write_all(&[marker]).map_err(io_error)?;
        }
        self.file.write_all(&length.to_le_bytes()).map_err(io_error)?;
        write(&mut self.file)?;
        self.position += count;
        Ok(())
    }

    pub fn write_single_join_record(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.write_frame(&[3])?;
        if let Some(spans) = RecordSpans::exact(batch, IPC_ALIGNMENT, memory)? {
            return self.write_spanned_record(&spans);
        }
        self.write_record(batch, memory)
    }

    /// Writes a batch whose fixed schema the caller retains through spill and replay.
    pub fn write_record(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        let overflow = || invalid("join-spill", "Arrow spill encoding exceeds addressable memory");
        let bytes = batch.schema_ref().fields().iter().try_fold(8192usize, |bytes, field| {
            field.size().checked_mul(8).and_then(|size| bytes.checked_add(size)).ok_or_else(overflow)
        })?;
        let bound = rtdb_columnar::shared_allocation_size(batch)?.checked_mul(6)
            .and_then(|body| body.checked_add(bytes)).ok_or_else(overflow)?;
        let _scratch = memory.reserve(bound)?;
        let (dictionaries, data) = IpcDataGenerator::default().encode(
            batch, &mut DictionaryTracker::new(false), &IpcWriteOptions::default(), &mut CompressionContext::default(),
        ).map_err(ipc_error)?;
        if !dictionaries.is_empty() { return Err(invalid("join-spill", "Spilled records require a dictionary-free schema")); }
        let header = (data.ipc_message.len() as u64).to_le_bytes();
        self.write_frame_parts(&[&header, &data.ipc_message, &data.arrow_data])
    }

    pub fn write_spanned_record(&mut self, record: &RecordSpans) -> Result<()> {
        let (metadata, body) = record.metadata().map_err(ipc_error)?;
        let header = (metadata.len() as u64).to_le_bytes();
        let length = 8u64.checked_add(metadata.len() as u64).and_then(|len| len.checked_add(body as u64))
            .ok_or_else(|| invalid("row-size", "Spill row size overflow"))?;
        self.write_frame_with(None, length, |file| {
            file.write_all(&header).map_err(io_error)?;
            file.write_all(&metadata).map_err(io_error)?;
            record.write_body(file).map_err(io_error)
        })
    }

    fn write_arrow(&mut self, marker: Option<u8>, batch: &RecordBatch, schema_bytes: usize, memory: &Arc<MemoryBudget>, error: &str) -> Result<()> {
        const MESSAGE_PREFIX_BYTES: usize = 8;
        const END_MARKER: [u8; MESSAGE_PREFIX_BYTES] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];
        let ipc_error = |cause| match cause {
            ArrowError::IoError(_, cause) => io_error(cause),
            cause => invalid(error, cause),
        };
        let options = IpcWriteOptions::try_new(IPC_ALIGNMENT, false, MetadataVersion::V5).map_err(ipc_error)?;
        let generator = IpcDataGenerator::default();
        let spans = RecordSpans::exact(batch, IPC_ALIGNMENT, memory)?;
        let _scratch = if spans.is_none() {
            let bound = batch.get_array_memory_size().checked_mul(6)
                .and_then(|bytes| bytes.checked_add(schema_bytes.checked_mul(8)?))
                .and_then(|bytes| bytes.checked_add(8192))
                .ok_or_else(|| invalid(error, "Arrow spill allocation bound overflow"))?;
            Some(memory.reserve(bound)?)
        } else { None };
        let mut tracker = DictionaryTracker::new(false);
        let schema = generator.schema_to_bytes_with_dictionary_tracker(batch.schema_ref(), &mut tracker, &options);
        let (dictionaries, record, span_body) = if let Some(spans) = &spans {
            let (ipc_message, body) = spans.metadata().map_err(|cause| invalid(error, cause))?;
            (Vec::new(), EncodedData { ipc_message, arrow_data: Vec::new() }, body)
        } else {
            let (dictionaries, record) = generator.encode(batch, &mut tracker, &options, &mut CompressionContext::default())
                .map_err(ipc_error)?;
            (dictionaries, record, 0)
        };
        let overflow = || invalid(error, "Arrow spill frame size overflow");
        let length = [&schema].into_iter().chain(&dictionaries).chain([&record])
            .try_fold(END_MARKER.len().checked_add(span_body).ok_or_else(overflow)?, |length, message| {
                let metadata = message.ipc_message.len().checked_add(MESSAGE_PREFIX_BYTES)
                    .and_then(|bytes| bytes.checked_next_multiple_of(IPC_ALIGNMENT)).ok_or_else(overflow)?;
                i32::try_from(metadata - MESSAGE_PREFIX_BYTES).map_err(|_| overflow())?;
                length.checked_add(metadata)
                    .and_then(|bytes| bytes.checked_add(message.arrow_data.len())).ok_or_else(overflow)
            })?;
        self.write_frame_with(marker, u64::try_from(length).map_err(|_| overflow())?, |file| {
            for message in [schema].into_iter().chain(dictionaries).chain([record]) {
                write_message(&mut *file, message, &options).map_err(ipc_error)?;
            }
            if let Some(spans) = &spans { spans.write_body(file).map_err(io_error)?; }
            file.write_all(&END_MARKER).map_err(io_error)
        })
    }

    /// Writes a whole page, as XTDB's spill writes whole Arrow batches: as one Arrow record where its columns have one,
    /// otherwise as its fragments. A budget or quota that cannot hold the page fails the query.
    pub fn write_columns(&mut self, batch: &ColumnBatch, schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>) -> Result<()> {
        if batch.len == 0 { return self.write_frame(&[0]); }
        if with_borrowed_record(batch, schema, memory, |record| {
            let schema_bytes = rtdb_plan::schema_allocation_bound(schema)?;
            self.write_arrow(Some(1), record, schema_bytes, memory, "spill-columns")
        })? {
            return Ok(());
        }
        let mut fragments = FragmentBytes::new(memory)?;
        encode_batch(batch, memory, &mut fragments)?;
        let bytes = fragments.as_slice();
        self.write_frame_with(Some(2), bytes.len() as u64, |file| file.write_all(bytes).map_err(io_error))
    }

    pub fn finish(mut self) -> Result<Arc<SpillFile>> {
        self.file.flush().map_err(io_error)?;
        Ok(self.retained)
    }
}

type FragmentVector<'a> = (&'a ArrayRef, &'a Arc<ArrowField>, &'a Option<LogicalType>, &'a Arc<MemoryReservation>);

fn reassemble_fragments(mut sources: Vec<ColumnBatch>, width: usize, memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    let outside_source = || invalid("column-gather", "Row position is outside its source batch");
    if sources.is_empty() { return Err(invalid("invalid-spill", "Spilled page has no Arrow fragments")); }
    if sources.iter().any(|source| source.columns.len() < width) { return Err(outside_source()); }
    if sources.len() == 1 { return Ok(sources.pop().expect("One spill fragment remains")); }

    let rows = sources.iter().try_fold(0usize, |rows, source| {
        rows.checked_add(source.len).ok_or_else(|| invalid("invalid-spill", "Spilled page row count overflow"))
    })?;
    if rows == 0 { return Err(outside_source()); }
    let nonempty = sources.iter().filter(|source| source.len != 0);
    let count = nonempty.clone().count();
    let mut expansion = None;
    let bytes = width.checked_mul(size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(bytes)?;
    let lease = Arc::get_mut(&mut reservation).expect("The spill page owns its metadata");
    let mut columns = Vec::with_capacity(width);
    for position in 0..width {
        let vectors = nonempty.clone().map(|source| spill_fragment_vector(source, position));
        let mut first_layout = None;
        let mut keep_spans = false;
        let mut compatible = true;
        let mut bytes = count.checked_mul(size_of::<Option<StoredVector>>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
        for (source, vector) in nonempty.clone().zip(vectors.clone()) {
            let Some(vector) = vector else {
                compatible = false;
                break;
            };
            let layout = vector.map(|(_, field, logical, _)| (field, logical));
            keep_spans |= *first_layout.get_or_insert(layout) != layout
                || matches!(&source.columns[position], Column::Selected(_));
            if let Some((array, _, logical, _)) = vector {
                keep_spans |= nested_layout(array.data_type()) || array.data_type() == &DataType::Null;
                bytes = bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?)
                    .ok_or_else(size_error)?;
            }
        }
        if compatible && keep_spans {
            if expansion.is_none() {
                let span_bytes = count.checked_mul(size_of::<usize>())
                    .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
                let reservation = memory.reserve(span_bytes)?;
                let mut end = 0;
                let ends = nonempty.clone().map(|source| { end += source.len; end }).collect();
                expansion = Some(RowExpansion::PageSpans(Arc::new(PageSpans::new(ends, reservation))));
            }
            lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
            let mut vectors_out = Vec::with_capacity(count);
            vectors_out.extend(vectors.map(|vector| {
                vector.expect("The spill fragment has a full vector").map(|(array, field, logical, owner)| {
                    (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner)))
                })
            }));
            let cells = SelectedRows::Expanded {
                expansion: expansion.as_ref().expect("The spill page owns its spans").clone(),
                rows: 0..rows,
                input: None,
            };
            columns.push(Column::Selected(SelectedColumn { sources: Arc::new(vectors_out), cells }));
        } else {
            let cells = sources.iter().enumerate().flat_map(|(index, source)| {
                (0..source.len).map(move |row| Some((index, row)))
            });
            let (column, _scratch) = gather_column_cells(|index| &sources[index], cells, rows, position, false, memory)?;
            lease.grow_to(lease.bytes().checked_add(column.retained_bytes()?).ok_or_else(size_error)?)?;
            columns.push(column);
        }
    }
    ColumnBatch::settled(columns, rows, reservation)
}

fn spill_fragment_vector(batch: &ColumnBatch, position: usize) -> Option<Option<FragmentVector<'_>>> {
    let owner = batch.column_reservation(position);
    match &batch.columns[position] {
        Column::Arrow { array, field, logical } if array.len() == batch.len => {
            let absent = array.data_type() == &DataType::Null && field.is_nullable() && logical.as_ref() != Some(&LogicalType::Nothing);
            Some((!absent).then_some((array, field, logical, owner)))
        }
        Column::Selected(selected) if selected.cells.len() == batch.len => {
            let (source, rows) = selected.cells.contiguous(0..batch.len)?;
            if rows.start != 0 { return None; }
            match selected.sources.get(source)?.as_ref() {
                Some((array, field, logical, custody)) if array.len() == batch.len => {
                    Some(Some((array, field, logical, custody.as_ref().unwrap_or(owner))))
                }
                Some(_) => None,
                None => Some(None),
            }
        }
        _ => None,
    }
}

pub struct SpillReader {
    file: BufReader<SpillSource>,
    retained: Arc<SpillFile>,
    memory: Arc<MemoryBudget>,
    cancellation: [CancellationToken; 2],
}

const REPLAY_CHUNK_BYTES: usize = 64 << 10;

fn cancelled() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Interrupted, "xtdb/query-cancelled", "Query execution was cancelled")
}

fn check_cancelled(cancellation: &[CancellationToken; 2]) -> Result<()> {
    if cancellation.iter().any(CancellationToken::is_cancelled) { return Err(cancelled()); }
    Ok(())
}

fn read_frame_body(file: &mut impl Read, bytes: &mut [u8], cancellation: &[CancellationToken; 2]) -> Result<()> {
    for chunk in bytes.chunks_mut(REPLAY_CHUNK_BYTES) {
        check_cancelled(cancellation)?;
        file.read_exact(chunk).map_err(io_error)?;
    }
    Ok(())
}

impl SpillReader {
    pub fn seek(&mut self, offset: u64) -> Result<()> {
        if offset > self.retained.bytes.load(Ordering::Relaxed) { return Err(invalid("invalid-spill","Spill offset exceeds its file")); }
        self.file.seek(SeekFrom::Start(offset)).map_err(io_error)?;
        Ok(())
    }
    pub fn rewind(&mut self) -> Result<()> { self.file.seek(SeekFrom::Start(0)).map_err(io_error)?; Ok(()) }
    fn read_frame_length(&mut self) -> std::io::Result<Option<u64>> {
        let mut prefix = [0u8; 8];
        if self.file.read(&mut prefix[..1])? == 0 { return Ok(None); }
        self.file.read_exact(&mut prefix[1..])?;
        Ok(Some(u64::from_le_bytes(prefix)))
    }

    pub fn read_frame(&mut self, expansion: usize) -> Result<Option<(Vec<u8>, Arc<MemoryReservation>)>> {
        check_cancelled(&self.cancellation)?;
        let Some(length) = self.read_frame_length().map_err(io_error)? else { return Ok(None); };
        let length = usize::try_from(length).map_err(io_error)?;
        if length as u64 > self.retained.bytes.load(Ordering::Relaxed) { return Err(invalid("invalid-spill", "Spill row exceeds its file")); }
        let bound = length.checked_mul(expansion).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid("row-size", "Decoded spill size overflow"))?;
        let reservation = self.memory.reserve(bound)?;
        let mut bytes = vec![0; length];
        read_frame_body(&mut self.file, &mut bytes, &self.cancellation)?;
        Ok(Some((bytes, reservation)))
    }

    pub fn read_arrow(&mut self, allow_empty: bool, error: &str) -> Result<Option<OwnedBatch>> {
        let Some((bytes, mut reservation)) = self.read_frame(6)? else { return Ok(None); };
        let ipc_error = |cause: arrow_schema::ArrowError| invalid(error, cause);
        let mut bytes = Buffer::from_vec(bytes);
        let mut ipc = StreamDecoder::new();
        let batch = ipc.decode(&mut bytes).map_err(ipc_error)?
            .ok_or_else(|| invalid("invalid-spill", "Arrow spill frame contains no batch"))?;
        if (!allow_empty && batch.num_rows() == 0) || ipc.decode(&mut bytes).map_err(ipc_error)?.is_some() || !bytes.is_empty() {
            return Err(invalid("invalid-spill", "Arrow spill frame must contain exactly one admissible batch"));
        }
        ipc.finish().map_err(ipc_error)?;
        drop(ipc);
        let overflow = || invalid(error, "Arrow spill size overflow");
        let schema = batch.schema_ref().fields().iter().try_fold(256usize, |bytes, field| {
            field.size().checked_mul(4).and_then(|size| bytes.checked_add(size))
                .and_then(|bytes| bytes.checked_add(std::mem::size_of::<rtdb_query_columnar::Column>())).ok_or_else(overflow)
        })?;
        let bytes = rtdb_columnar::shared_allocation_size(&batch)?.checked_add(schema).ok_or_else(overflow)?;
        let lease = Arc::get_mut(&mut reservation).expect("The spill decoder owns its reservation");
        if bytes > lease.bytes() { lease.grow_to(bytes)?; } else { lease.shrink_to(bytes)?; }
        OwnedBatch::with_reservation(batch, reservation).map(Some)
    }

    pub fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>> {
        check_cancelled(&self.cancellation)?;
        let Some(length) = self.read_frame_length()
            .map_err(|error| io_error(format_args!("Reading spill page marker length: {error}")))? else { return Ok(None); };
        if length != 1 { return Err(invalid("invalid-spill", "Spill page marker must be one byte")); }
        let mut marker = [0];
        self.file.read_exact(&mut marker)
            .map_err(|error| io_error(format_args!("Reading spill page marker: {error}")))?;
        self.read_columns_frame(&marker, width)
    }

    pub fn read_columns_frame(&mut self, marker: &[u8], width: usize) -> Result<Option<ColumnBatch>> {
        match marker {
            [0] => ColumnBatch::empty_with_width(width, &self.memory).map(Some),
            [1] => {
                let batch = self.read_arrow(false, "spill-columns")?
                    .ok_or_else(|| invalid("invalid-spill", "Spilled Arrow page is absent"))?;
                ColumnBatch::from_owned(batch).map(Some)
            }
            [2] => {
                let (bytes, charge) = self.read_frame(1)?
                    .ok_or_else(|| invalid("invalid-spill", "Spilled Arrow fragments are absent"))?;
                let bytes = rtdb_columnar::retain_buffer(&Buffer::from_vec(bytes), &charge);
                drop(charge);
                let batches = decode_batches(bytes, &self.memory)?;
                reassemble_fragments(batches, width, &self.memory).map(Some)
            }
            _ => Err(invalid("invalid-spill", "Invalid spill page header")),
        }
    }

    pub fn read_record(&mut self, schema: &SchemaRef, retained_metadata: usize) -> Result<Option<OwnedBatch>> {
        let Some((frame, mut reservation)) = self.read_frame(8)? else { return Ok(None); };
        let bytes = Buffer::from_vec(frame);
        let type_error = || invalid("join-spill", "Malformed Arrow record frame");
        let size = bytes.get(..8).and_then(|prefix| prefix.try_into().ok())
            .map(u64::from_le_bytes).and_then(|size| usize::try_from(size).ok()).ok_or_else(type_error)?;
        let offset = size.checked_add(8).filter(|size| *size <= bytes.len()).ok_or_else(type_error)?;
        let message = arrow_ipc::root_as_message(&bytes[8..offset]).map_err(ipc_error)?;
        let metadata = message.header_as_record_batch().ok_or_else(type_error)?;
        let body = bytes.slice(offset);
        if message.bodyLength() as u64 != body.len() as u64 { return Err(type_error()); }
        if metadata.compression().is_some() {
            return Err(type_error());
        }
        let buffers = metadata.buffers().ok_or_else(type_error)?;
        for buffer in buffers {
            let start = usize::try_from(buffer.offset()).map_err(|_| type_error())?;
            let length = usize::try_from(buffer.length()).map_err(|_| type_error())?;
            if start.checked_add(length).is_none_or(|end| end > body.len()) { return Err(type_error()); }
        }
        let batch = read_record_batch(&body, metadata, Arc::clone(schema), &Default::default(), None, &message.version()).map_err(ipc_error)?;
        let retained = rtdb_columnar::shared_allocation_size(&batch)?.checked_add(512)
            .and_then(|bytes| bytes.checked_add(retained_metadata))
            .ok_or_else(|| invalid("join-spill", "Decoded spill size exceeds addressable memory"))?;
        let lease = Arc::get_mut(&mut reservation).expect("The spill decoder owns its reservation");
        if retained > lease.bytes() { lease.grow_to(retained)?; } else { lease.shrink_to(retained)?; }
        OwnedBatch::with_reservation(batch, reservation).map(Some)
    }
}

/// The buffer of each spill writer.
const WRITER_BUFFER_BYTES: usize = 8 << 10;

fn ipc_error(error: impl std::fmt::Display) -> rtdb_value::error::Anomaly { invalid("join-spill", error) }

fn io_error(error: impl std::fmt::Display) -> rtdb_value::error::Anomaly { rtdb_value::error::Anomaly::fault("rtdb.query/spill-io", error.to_string()) }

#[cfg(test)]
impl SpillFile {
    fn test_reader(self: &Arc<Self>, memory: &Arc<MemoryBudget>) -> Result<SpillReader> {
        self.reader(Arc::clone(memory), [CancellationToken::new(), CancellationToken::new()])
    }
}

#[test]
fn cancelled_spill_body_stops_before_the_next_chunk() {
    struct CancelAfterRead<'a> {
        input: std::io::Cursor<&'a [u8]>,
        cancellation: &'a CancellationToken,
    }

    impl Read for CancelAfterRead<'_> {
        fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
            let read = self.input.read(bytes)?;
            self.cancellation.cancel();
            Ok(read)
        }
    }

    let cancellation = [CancellationToken::new(), CancellationToken::new()];
    let data = vec![7; REPLAY_CHUNK_BYTES + 1];
    let mut reader = CancelAfterRead { input: std::io::Cursor::new(&data[..]), cancellation: &cancellation[0] };
    let mut output = vec![0; data.len()];

    assert_eq!(read_frame_body(&mut reader, &mut output, &cancellation).unwrap_err(), cancelled());
    assert_eq!(reader.input.position(), REPLAY_CHUNK_BYTES as u64);
}

#[test]
fn a_configured_spill_limit_refuses_past_it() {
    let unlimited = SpillRegion::new(u64::MAX).unwrap();
    unlimited.reserve(1 << 40).unwrap();
    unlimited.reserve(1 << 40).unwrap();
    let limited = SpillRegion::new(1 << 10).unwrap();
    limited.reserve(1 << 10).unwrap();
    assert!(limited.reserve(1).unwrap_err().is(AnomalyKind::ConfigurationLimitExceeded));
}

#[test]
fn empty_spill_page_needs_only_its_output_reservation() {
    let memory = MemoryBudget::new(256);
    let spill = Arc::new(SpillRegion::new(9).unwrap());
    let batch = ColumnBatch::empty_with_width(0, &memory).unwrap();
    let mut writer = spill.create().unwrap();
    writer.write_columns(&batch, &rtdb_plan::Schema::default(), &memory).unwrap();
    drop(batch);

    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    let page = reader.read_columns(0).unwrap().unwrap();
    assert_eq!(page.len, 0);
    assert!(page.columns.is_empty());
    assert!(reader.read_columns(0).unwrap().is_none());
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn malformed_column_spill_markers_fail_before_body_admission() {
    let memory = MemoryBudget::new(0);
    let spill = Arc::new(SpillRegion::new(64).unwrap());
    let missing_marker = 1u64.to_le_bytes();
    let zero_width = 0u64.to_le_bytes();
    let wide_marker = u64::MAX.to_le_bytes();
    let unknown_marker = [1, 0, 0, 0, 0, 0, 0, 0, 3];
    for (bytes, code, message) in [
        (&missing_marker[..1], "rtdb.query/spill-io", "Reading spill page marker length"),
        (&missing_marker[..], "rtdb.query/spill-io", "Reading spill page marker:"),
        (&zero_width[..], "rtdb.query/invalid-spill", "Spill page marker must be one byte"),
        (&wide_marker[..], "rtdb.query/invalid-spill", "Spill page marker must be one byte"),
        (&unknown_marker[..], "rtdb.query/invalid-spill", "Invalid spill page header"),
    ] {
        let mut writer = spill.create().unwrap();
        writer.file.write_all(bytes).unwrap();
        let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
        let error = reader.read_columns(0).err().unwrap();
        assert_eq!(error.code, code);
        assert!(error.message.as_deref().unwrap().starts_with(message));
    }
}

#[test]
fn join_spill_replays_small_records_across_offsets() {
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    let memory = MemoryBudget::new(1 << 20);
    let scratch = MemoryBudget::new(1 << 20);
    let spill = Arc::new(SpillRegion::new(1536).unwrap());
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Utf8, true),
    ]));
    let batch = |key, value| RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![key])), Arc::new(StringArray::from(vec![value])),
    ]).unwrap();
    let first = batch(1, Some("first"));
    let second = batch(2, None);
    let mut writer = spill.create().unwrap();
    writer.write_single_join_record(&first, &scratch).unwrap();
    let offset = writer.position().unwrap();
    writer.write_single_join_record(&second, &scratch).unwrap();
    assert_eq!(scratch.used_bytes(), 0);
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    reader.seek(offset).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [3]);
    assert_eq!(reader.read_record(&schema, 0).unwrap().unwrap().batch(), &second);
    assert!(reader.read_record(&schema, 0).unwrap().is_none());
    reader.rewind().unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [3]);
    assert_eq!(reader.read_record(&schema, 0).unwrap().unwrap().batch(), &first);
    drop(reader);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.retained_bytes(), 0);
}

#[test]
fn single_join_spill_matches_the_encoded_record_with_only_span_scratch() {
    use arrow_array::{ArrayRef, BooleanArray, Int64Array};

    let memory = MemoryBudget::new(1 << 24);
    let scratch = MemoryBudget::new(1 << 17);
    let rows = 1 << 15;
    let flags: BooleanArray = (0..=rows).map(|row| (row % 3 != 0).then_some(row % 2 == 0)).collect();
    let batch = RecordBatch::try_from_iter([
        ("key", Arc::new(Int64Array::from(vec![17; rows])) as ArrayRef),
        ("flag", Arc::new(flags.slice(1, rows)) as ArrayRef),
    ]).unwrap();
    let owned = OwnedBatch::new(batch, &memory).unwrap();
    let batch = owned.batch();
    let (dictionaries, encoded) = IpcDataGenerator::default().encode(
        batch, &mut DictionaryTracker::new(false), &IpcWriteOptions::default(), &mut CompressionContext::default(),
    ).unwrap();
    assert!(dictionaries.is_empty());
    assert!(encoded.arrow_data.len() > scratch.limit_bytes());
    let mut expected = Vec::new();
    expected.extend_from_slice(&(encoded.ipc_message.len() as u64).to_le_bytes());
    expected.extend_from_slice(&encoded.ipc_message);
    expected.extend_from_slice(&encoded.arrow_data);
    let size = expected.len() as u64 + 17;

    let spill = Arc::new(SpillRegion::new(size + 9).unwrap());
    let mut writer = spill.create().unwrap();
    writer.write_single_join_record(batch, &scratch).unwrap();
    assert_eq!(writer.position().unwrap(), size);
    let error = writer.write_single_join_record(batch, &scratch).unwrap_err();
    assert_eq!(error.code, "rtdb.query/spill-limit");
    assert!(error.is(AnomalyKind::ConfigurationLimitExceeded));
    assert_eq!(writer.position().unwrap(), size + 9);
    assert_eq!(spill.retained_bytes(), size + 9);
    assert_eq!(scratch.used_bytes(), 0);

    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [3]);
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, expected);
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [3]);
    assert!(reader.read_frame(1).unwrap().is_none());
    reader.rewind().unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [3]);
    assert_eq!(reader.read_record(batch.schema_ref(), 0).unwrap().unwrap().batch(), batch);
    drop((reader, owned));
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.retained_bytes(), 0);
}

#[test]
fn homogeneous_spill_writes_exact_ipc_framing_and_checks_quota_before_writing() {
    use arrow_array::{Array, builder::StringDictionaryBuilder, types::Int32Type};
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{Field, Schema};

    let memory = MemoryBudget::new(1 << 20);
    let mut dictionary = StringDictionaryBuilder::<Int32Type>::new();
    dictionary.append_value("left");
    dictionary.append_value("right");
    dictionary.append_value("left");
    let dictionary = dictionary.finish();
    let schema = Arc::new(Schema::new(vec![Field::new("key", dictionary.data_type().clone(), false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(dictionary)]).unwrap();
    let batch = OwnedBatch::new(batch, &memory).unwrap();
    let mut reference = StreamWriter::try_new(Vec::new(), batch.batch().schema_ref()).unwrap();
    reference.write(batch.batch()).unwrap();
    let expected = reference.into_inner().unwrap();
    let size = expected.len() as u64 + 8;

    let spill = Arc::new(SpillRegion::new(size).unwrap());
    let mut writer = spill.create().unwrap();
    writer.write_arrow(None, batch.batch(), 0, &memory, "spill-columns").unwrap();
    assert_eq!(writer.write_arrow(None, batch.batch(), 0, &memory, "spill-columns").unwrap_err().code, "rtdb.query/spill-limit");
    assert_eq!(writer.position().unwrap(), size);
    assert_eq!(spill.retained_bytes(), size);
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, expected);
    assert!(reader.read_frame(1).unwrap().is_none());
    drop((reader, batch));
    assert_eq!(spill.retained_bytes(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

/// Zero is a quota like any other, not a switch: it refuses the first byte written, plain or sealed.
#[test]
fn a_zero_spill_quota_refuses_the_first_byte_as_an_exceeded_temporary_file_limit() {
    for spill in [SpillRegion::new(0).unwrap(), SpillRegion::sealed(0).unwrap()] {
        let spill = Arc::new(spill);
        let mut writer = spill.create().unwrap();
        let error = writer.write_frame(&[0]).unwrap_err();
        assert_eq!(error.code, "rtdb.query/spill-limit");
        assert!(error.is(AnomalyKind::ConfigurationLimitExceeded));
        drop(writer);
        assert_eq!(spill.retained_bytes(), 0);
    }
}

#[test]
fn column_spill_lends_funded_nested_payloads_to_the_writer() {
    use rtdb_query_columnar::Column;
    use arrow_ipc::writer::StreamWriter;
    use rtdb_plan::{Binder, Schema};
    use rtdb_value::{logical::{LogicalType, ScalarType}, value::Value};

    let memory = MemoryBudget::new(2 << 20);
    let replay_memory = MemoryBudget::new(32 << 20);
    let ty = LogicalType::list(LogicalType::Scalar(ScalarType::Binary));
    let value = Value::list(vec![Value::Binary(vec![47; 1 << 20])]);
    let field = rtdb_columnar::to_field("input", &ty).unwrap()
        .with_metadata([("label".into(), "payload".into())].into());
    let array = rtdb_columnar::build_array(&ty, std::slice::from_ref(&value)).unwrap();
    let source = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![field.clone()])), vec![array]).unwrap();
    let batch = ColumnBatch::from_owned(OwnedBatch::new(source.clone(), &memory).unwrap()).unwrap();
    let schema = Schema::new(vec![Binder::default().field("output", None, ty).unwrap()]).unwrap();
    let retained = memory.used_bytes();
    assert!(retained > 1 << 20);

    let expected_field = field.with_name("output");
    let expected = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![expected_field.clone()])), source.columns().to_vec()).unwrap();
    let mut reference = StreamWriter::try_new(Vec::new(), expected.schema_ref()).unwrap();
    reference.write(&expected).unwrap();
    let bytes = reference.into_inner().unwrap();
    let size = bytes.len() as u64 + 17;

    let spill = Arc::new(SpillRegion::new(size + 9).unwrap());
    let mut writer = spill.create().unwrap();
    writer.write_columns(&batch, &schema, &memory).unwrap();
    assert_eq!(writer.write_columns(&batch, &schema, &memory).unwrap_err().code, "rtdb.query/spill-limit");
    assert_eq!(writer.position().unwrap(), size);
    assert_eq!(spill.peak_bytes(), size);
    assert_eq!(memory.used_bytes(), retained);
    drop(batch);
    assert_eq!(memory.used_bytes(), 0);

    let file = writer.finish().unwrap();
    let mut reader = file.test_reader(&replay_memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [1]);
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, bytes);
    reader.rewind().unwrap();
    let page = reader.read_columns(1).unwrap().unwrap();
    let Column::Arrow { array, field, .. } = &page.columns[0] else { panic!("Expected a single Arrow record") };
    assert_eq!(field.as_ref(), &expected_field);
    assert_eq!(page.columns[0].value(0).unwrap(), value);
    assert!(reader.read_columns(1).unwrap().is_none());
    let array = Arc::clone(array);
    drop((page, reader, file));
    assert_eq!(spill.retained_bytes(), 0);
    assert!(replay_memory.used_bytes() > 1 << 20);
    drop(array);
    assert_eq!(replay_memory.used_bytes(), 0);
}

#[test]
fn homogeneous_spill_streams_exact_ipc_with_only_span_scratch() {
    use arrow_array::{ArrayRef, BooleanArray, Int64Array, ListArray, types::Int32Type};
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{Field, Schema};

    let memory = MemoryBudget::new(1 << 24);
    let scratch = MemoryBudget::new(1 << 18);
    let len = (1 << 15) + 1;
    let numeric = Arc::new(Int64Array::from(vec![17; len])) as ArrayRef;
    let flags: BooleanArray = (0..len + 1).map(|row| match row % 3 {
        0 => Some(false), 1 => Some(true), _ => None,
    }).collect();
    let flags = Arc::new(flags.slice(1, len)) as ArrayRef;
    let list = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        (0..len).map(|row| (row % 2 == 0).then_some([Some(2), None])),
    )) as ArrayRef;
    let schema = Arc::new(Schema::new_with_metadata(vec![
        Field::new("number", numeric.data_type().clone(), false).with_metadata([("unit".into(), "rows".into())].into()),
        Field::new("flag", flags.data_type().clone(), true),
        Field::new("list", list.data_type().clone(), true),
    ], [("page".into(), "spill".into())].into()));
    let batch = OwnedBatch::new(RecordBatch::try_new(schema, vec![numeric, flags, list]).unwrap(), &memory).unwrap();
    let mut reference = StreamWriter::try_new(Vec::new(), batch.batch().schema_ref()).unwrap();
    reference.write(batch.batch()).unwrap();
    let expected = reference.into_inner().unwrap();
    let size = expected.len() as u64 + 17;

    let spill = Arc::new(SpillRegion::new(size + 9).unwrap());
    let mut writer = spill.create().unwrap();
    writer.write_arrow(Some(1), batch.batch(), 0, &scratch, "spill-columns").unwrap();
    let error = writer.write_arrow(Some(1), batch.batch(), 0, &scratch, "spill-columns").unwrap_err();
    assert_eq!(error.code, "rtdb.query/spill-limit");
    assert_eq!(writer.position().unwrap(), size);
    assert_eq!(spill.retained_bytes(), size);
    assert_eq!(spill.peak_bytes(), size);
    assert_eq!(scratch.used_bytes(), 0);
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [1]);
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, expected);
    assert!(reader.read_frame(1).unwrap().is_none());
}

#[test]
fn homogeneous_spill_preserves_unused_bits_in_aligned_bitmap_slices() {
    use arrow_array::{ArrayRef, BooleanArray, Int32Array};
    use arrow_ipc::writer::StreamWriter;

    let memory = MemoryBudget::new(1 << 20);
    let spill = Arc::new(SpillRegion::new(1 << 16).unwrap());
    let arrays = [
        Arc::new(BooleanArray::from(vec![true; 8]).slice(0, 3)) as ArrayRef,
        Arc::new(Int32Array::from(vec![None, Some(1), None, Some(2), Some(3)]).slice(0, 3)) as ArrayRef,
    ];
    let mut writer = spill.create().unwrap();
    let expected = arrays.into_iter().map(|array| {
        let record = RecordBatch::try_from_iter([("value", array)]).unwrap();
        assert!(RecordSpans::exact(&record, IPC_ALIGNMENT, &memory).unwrap().is_none());
        let batch = OwnedBatch::new(record, &memory).unwrap();
        let mut reference = StreamWriter::try_new(Vec::new(), batch.batch().schema_ref()).unwrap();
        reference.write(batch.batch()).unwrap();
        writer.write_arrow(None, batch.batch(), 0, &memory, "spill-columns").unwrap();
        reference.into_inner().unwrap()
    }).collect::<Vec<_>>();
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    for frame in expected { assert_eq!(reader.read_frame(1).unwrap().unwrap().0, frame); }
    assert!(reader.read_frame(1).unwrap().is_none());
}

#[test]
fn spill_replays_mixed_struct_fields_as_arrow_positions() {
    use rtdb_query_columnar::{Column, ColumnBatch, pack_evaluated_column};
    use rtdb_plan::{Binder, Schema};
    use rtdb_value::{ordered::StructFields, value::Value};

    let memory = MemoryBudget::new(1 << 23);
    let spill = Arc::new(SpillRegion::new(1 << 20).unwrap());
    let values = [
        Value::Struct(StructFields::from([("a".into(), Value::I64(3))])),
        Value::Struct(StructFields::from([("b".into(), Value::Utf8("text".into()))])),
        Value::Struct(StructFields::from([("a".into(), Value::I64(5))])),
    ];
    let ty = values.iter().map(Value::logical_type).reduce(|left, right| left.join(&right)).unwrap();
    let schema = Schema::new(vec![Binder::default().field("doc", None, ty).unwrap()]).unwrap();
    let (column, charge) = pack_evaluated_column(&values, &memory).unwrap();
    let mut batch = ColumnBatch::settled(vec![], values.len(), memory.reserve(256).unwrap()).unwrap();
    batch.append_column(column, charge, &memory).unwrap();

    let mut writer = spill.create().unwrap();
    writer.write_columns(&batch, &schema, &memory).unwrap();
    let file = writer.finish().unwrap();
    let wire_bytes = usize::try_from(spill.retained_bytes()).unwrap();
    let tight_memory = MemoryBudget::new(wire_bytes + (56 << 10));
    let mut tight_reader = file.test_reader(&tight_memory).unwrap();
    let detached = tight_reader.read_columns(1).unwrap().unwrap();
    for (row, expected) in values.iter().enumerate() {
        assert_eq!(&detached.columns[0].value(row).unwrap(), expected);
    }
    assert!(tight_reader.read_columns(1).unwrap().is_none());
    drop((tight_reader, detached));
    assert_eq!(tight_memory.used_bytes(), 0);

    let replay_memory = MemoryBudget::new(1 << 23);
    let mut reader = file.test_reader(&replay_memory).unwrap();
    let mut wide_reader = file.test_reader(&replay_memory).unwrap();
    assert_eq!(wide_reader.read_columns(2).err().unwrap().code, "rtdb.query/column-gather");
    drop(wide_reader);
    drop(file);
    let replayed = reader.read_columns(1).unwrap().unwrap();
    let Column::Selected(selected) = &replayed.columns[0] else { panic!("Expected mixed Arrow fields") };
    let retained = {
        let (source, _, _) = selected.source_layouts().next().unwrap();
        let source = source.as_any().downcast_ref::<arrow_array::StructArray>().unwrap();
        Arc::clone(source.column(0))
    };
    for (row, expected) in values.into_iter().enumerate() {
        assert_eq!(replayed.columns[0].value(row).unwrap(), expected);
    }
    assert!(reader.read_columns(1).unwrap().is_none());
    drop((reader, replayed));
    assert_eq!(spill.retained_bytes(), 0);
    assert!(replay_memory.used_bytes() > 0);
    drop(retained);
    assert_eq!(replay_memory.used_bytes(), 0);
}

#[test]
fn mixed_spill_replays_wide_decimal_parameters_inside_a_selected_record() {
    use rtdb_query_columnar::pack_evaluated_column;
    use rtdb_plan::{Binder, Schema};
    use rtdb_value::{decimal_text::DecimalValue, ordered::StructFields, value::Value};

    let memory = MemoryBudget::new(8 << 20);
    let spill = Arc::new(SpillRegion::new(1 << 20).unwrap());
    let amount = Value::Decimal(DecimalValue::new(72i64.to_be_bytes().to_vec(), 300, 130, 64).unwrap());
    let values = [
        Value::Struct(StructFields::from([("amount".into(), amount)])),
        Value::Struct(StructFields::from([("label".into(), Value::Utf8("text".into()))])),
    ];
    let ty = values[0].logical_type().join(&values[1].logical_type());
    let schema = Schema::new(vec![Binder::default().field("doc", None, ty).unwrap()]).unwrap();
    let (column, charge) = pack_evaluated_column(&values, &memory).unwrap();
    let mut batch = ColumnBatch::settled(vec![], values.len(), memory.reserve(256).unwrap()).unwrap();
    batch.append_column(column, charge, &memory).unwrap();

    let mut writer = spill.create().unwrap();
    writer.write_columns(&batch, &schema, &memory).unwrap();
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [2]);
    reader.rewind().unwrap();
    let replayed = reader.read_columns(1).unwrap().unwrap();
    assert_eq!(replayed.len, values.len());
    for (row, expected) in values.iter().enumerate() {
        assert_eq!(&replayed.columns[0].value(row).unwrap(), expected);
    }
    assert!(reader.read_columns(1).unwrap().is_none());
}

#[test]
fn mixed_spill_assembly_keeps_whole_fragments_and_distinguishes_missing_cells() {
    use arrow_array::{ArrayRef, Int64Array, NullArray, StructArray};
    use arrow_schema::{DataType, Field, Schema};
    use rtdb_value::{ordered::StructFields, value::Value};

    let backing = MemoryBudget::new(1 << 20);
    let memory = MemoryBudget::new(4096);
    let short = ColumnBatch::empty_with_width(0, &backing).unwrap();
    let error = reassemble_fragments(vec![short], 1, &memory).err().unwrap();
    assert_eq!(error.code, "rtdb.query/column-gather");
    let page = |array: ArrayRef| {
        let schema = Arc::new(Schema::new(vec![Field::new("x", array.data_type().clone(), true)]));
        let record = RecordBatch::try_new(schema, vec![array]).unwrap();
        ColumnBatch::from_owned(OwnedBatch::new(record, &backing).unwrap()).unwrap()
    };
    let rows = 4096;
    let input = vec![7i64; rows];
    let nested = StructArray::from(vec![(
        Arc::new(Field::new("a", DataType::Int64, false)), Arc::new(Int64Array::from(input)) as ArrayRef,
    )]);
    let fragments = vec![
        page(Arc::new(nested)),
        ColumnBatch::empty_with_width(1, &backing).unwrap(),
        page(Arc::new(Int64Array::from(vec![None, Some(42)]))),
        page(Arc::new(NullArray::new(1))),
    ];
    let replay = reassemble_fragments(fragments, 1, &memory).unwrap();
    assert_eq!(replay.len, rows + 3);
    assert_eq!(replay.columns.len(), 1);
    let column = &replay.columns[0];
    let nested = Value::Struct(StructFields::from([("a".into(), Value::I64(7))]));
    assert_eq!(column.value(0).unwrap(), nested);
    assert_eq!(column.value(rows - 1).unwrap(), nested);
    assert!(matches!(column.arrow_cell(rows), Some(Some((array, _, _, row))) if array.is_null(row)));
    assert_eq!(column.value(rows + 1).unwrap(), Value::I64(42));
    assert!(matches!(column.arrow_cell(rows + 2), Some(None)));
    assert!(backing.used_bytes() > 0);
    drop(replay);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(backing.used_bytes(), 0);
}

#[test]
fn malformed_spill_fragments_keep_the_decoder_error() {
    let memory = MemoryBudget::new(1 << 20);
    let spill = Arc::new(SpillRegion::new(64).unwrap());
    let mut writer = spill.create().unwrap();
    writer.write_frame(&[2]).unwrap();
    writer.write_frame(&[0; 7]).unwrap();
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    let error = reader.read_columns(1).err().unwrap();
    assert_eq!(error.code, "rtdb.query/fragment-decode");
    assert!(error.message.as_deref().unwrap().contains("fragment frame is truncated"));
}

#[cfg(test)]
#[test]
fn sealed_spill_files_hold_no_readable_rows_and_replay_from_any_offset() {
    let memory = MemoryBudget::new(1 << 20);
    let secret = b"an erased row's payload, which must not reach the disk in the clear".to_vec();
    let long = vec![7; REPLAY_CHUNK_BYTES * 2 + 3];
    let mut ciphertexts = Vec::new();
    for (region, readable) in [(SpillRegion::new(1 << 18).unwrap(), true), (SpillRegion::sealed(1 << 18).unwrap(), false), (SpillRegion::sealed(1 << 18).unwrap(), false)] {
        let spill = Arc::new(region);
        let mut writer = spill.create().unwrap();
        writer.write_frame(b"first").unwrap();
        let start = writer.position().unwrap();
        writer.write_frame(&secret).unwrap();
        writer.write_frame(&long).unwrap();
        let file = writer.finish().unwrap();
        let mut raw = Vec::new();
        file.handle.open().unwrap().read_to_end(&mut raw).unwrap();
        assert_eq!(raw.len() as u64, spill.retained_bytes(), "sealing keeps every frame's length");
        assert_eq!(raw.windows(secret.len()).any(|window| window == secret.as_slice()), readable);
        if !readable { ciphertexts.push(raw); }
        let mut reader = file.test_reader(&memory).unwrap();
        reader.seek(start).unwrap();
        assert_eq!(reader.read_frame(1).unwrap().unwrap().0, secret);
        assert_eq!(reader.read_frame(1).unwrap().unwrap().0, long);
        assert!(reader.read_frame(1).unwrap().is_none());
        reader.rewind().unwrap();
        assert_eq!(reader.read_frame(1).unwrap().unwrap().0, b"first".to_vec());
        drop((reader, file));
        assert_eq!(spill.retained_bytes(), 0);
    }
    assert_ne!(ciphertexts[0], ciphertexts[1], "each sealed file has its own key");
    assert_eq!(memory.used_bytes(), 0);
}

impl rtdb_query_aggregate::sort::RunReader for SpillReader {
    fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>> {
        SpillReader::read_columns(self, width)
    }
}
