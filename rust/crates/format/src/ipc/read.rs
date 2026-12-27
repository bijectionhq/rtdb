//! Arrow IPC file, stream, and schema message readers.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::{Cursor, Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{Buffer, MutableBuffer};
use rtdb_arrow_ipc::reader::FileDecoder;
use arrow_schema::{DataType, Schema, SchemaRef};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    FundedAllocation, FundedBatch, frame_digest::FRAME_DIGEST_LEN,
    ipc::message_place::{MessageFault, block_cut, lead, may_decode_to, metadata_place, next_room},
};
use rtdb_value::error::{Anomaly, Result};

use super::{
    admission::{
        FileLayout, StreamAdmission, StreamFrame, allocation_add, allocation_mul,
        block_message_bound, compressed_buffer_length, decoded_buffer_span, inspect_file, stream_message,
        validate_lz4_batch, validate_lz4_lengths, visit_stream_frames,
    },
    allocation::BLOCK_ALIGNMENT, block_root, decoded_schema, event_projection, funded::sole_grant, invalid, nulls,
    projection,
    read_error,
    read_step::{
        self, FilePageRoute, NormalizedHeaderRoute, StreamBodyAction, StreamSourceKind,
    },
    within,
};
use crate::arrow_tail::{TAIL_BYTES, TailFault, footer_place};
use crate::file_block::FileBlock;
use crate::page_directory::{PageDirectory, verify_frame};

pub struct ArrowFile {
    reader: Box<dyn RetainedReader>,
    pub(super) pages: PageDecoder,
    next_page: usize,
    encoded_page_sizes: Vec<usize>,
    page_decoding_bounds: Vec<usize>,
    published: Option<PublishedFrames>,
}

/// The digests every page read must have, and the charge of holding them.
struct PublishedFrames {
    digests: Vec<[u8; FRAME_DIGEST_LEN]>,
    _charge: Arc<MemoryReservation>,
}

/// A file of `length` bytes of which only some ranges are at hand, added as a reader needs them; reading outside them fails.
/// Clones share the ranges, so a caller can add a page's range to a reader it handed to an `ArrowFile`.
#[derive(Clone)]
pub struct SparseFile { length: u64, position: u64, ranges: Arc<std::sync::Mutex<Vec<(u64, Arc<dyn AsRef<[u8]> + Send + Sync>)>>> }
impl SparseFile {
    pub fn new(length: u64) -> Self { Self { length, position: 0, ranges: Default::default() } }
    /// Makes `bytes` the file's contents from `start`; a later range shadows an earlier one where they overlap.
    pub fn add(&self, start: u64, bytes: Arc<dyn AsRef<[u8]> + Send + Sync>) {
        if let Ok(mut ranges) = self.ranges.lock() { ranges.push((start, bytes)); }
    }
    /// Keeps only the ranges at and after `keep`, so that pages read before it release their bytes.
    pub fn retain_from(&self, keep: usize) {
        if let Ok(mut ranges) = self.ranges.lock() { let drop = ranges.len().saturating_sub(keep); ranges.drain(..drop); }
    }
}
impl Read for SparseFile {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if !read_step::sparse_read_in_bounds(buffer.is_empty(), self.position, self.length) { return Ok(0); }
        let ranges = self.ranges.lock().map_err(|_| std::io::Error::other("Sparse file ranges are poisoned"))?;
        let found = ranges.iter().rev().find(|(start, bytes)| {
            read_step::sparse_range_covers(*start, bytes.as_ref().as_ref().len() as u64, self.position)
        });
        let Some((start, bytes)) = found else { return Err(std::io::Error::other("Read outside the ranges fetched of a sparse file")) };
        let bytes = bytes.as_ref().as_ref();
        let offset = (self.position - start) as usize;
        let count = bytes.get(offset..).unwrap_or_default().read(buffer)?;
        self.position += count as u64;
        Ok(count)
    }
}
impl Seek for SparseFile {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        let next = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(offset) => self.length.checked_add_signed(offset),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
        }.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "Seek outside a sparse file"))?;
        self.position = next;
        Ok(next)
    }
}

trait RetainedReader: Read + Seek + Send {
    fn block_slice(&mut self, _range: Range<usize>, _record: bool, _alignment: usize) -> Result<Option<Buffer>> { Ok(None) }
}

struct StreamReader<R>(R);
impl<R: Read> Read for StreamReader<R> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> { self.0.read(bytes) }
}
impl<R: Seek> Seek for StreamReader<R> {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> { self.0.seek(position) }
}
impl<R: Read + Seek + Send> RetainedReader for StreamReader<R> {}

struct RangeReader<R, F> {
    reader: StreamReader<R>,
    retain: F,
}

impl<R: Read, F> Read for RangeReader<R, F> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> { self.reader.read(out) }
}

impl<R: Seek, F> Seek for RangeReader<R, F> {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> { self.reader.seek(position) }
}

impl<R, F> RetainedReader for RangeReader<R, F>
where
    R: Read + Seek + Send,
    F: FnMut(&mut R, Range<u64>) -> Result<Option<Bytes>> + Send,
{
    fn block_slice(&mut self, range: Range<usize>, record: bool, alignment: usize) -> Result<Option<Buffer>> {
        if !record || range.is_empty() { return Ok(None); }
        let Some(bytes) = (self.retain)(&mut self.reader.0, range.start as u64..range.end as u64)? else { return Ok(None); };
        if !read_step::block_slice_accepted(record, range.is_empty(), bytes.len(), range.len(), bytes.as_ptr().align_offset(alignment)) {
            return Ok(None);
        }
        Ok(Some(Buffer::from(bytes)))
    }
}

struct BufferedReader {
    buffer: Buffer,
    position: u64,
}
impl Read for BufferedReader {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let mut cursor = Cursor::new(self.buffer.as_slice());
        cursor.set_position(self.position);
        let read = cursor.read(bytes)?;
        self.position = cursor.position();
        Ok(read)
    }
}
impl Seek for BufferedReader {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        let mut cursor = Cursor::new(self.buffer.as_slice());
        cursor.set_position(self.position);
        self.position = cursor.seek(position)?;
        Ok(self.position)
    }
}
impl RetainedReader for BufferedReader {
    #[allow(unsafe_code)]
    fn block_slice(&mut self, range: Range<usize>, _record: bool, _alignment: usize) -> Result<Option<Buffer>> {
        Ok((range.end <= self.buffer.len()).then(|| {
            let view = self.buffer.slice_with_length(range.start, range.len());
            let start = std::ptr::NonNull::from(view.as_slice()).cast::<u8>();
            let length = view.len();
            // SAFETY: the owner is the view itself, which keeps the immutable file bytes alive at this address.
            unsafe { Buffer::from_custom_allocation(start, length, Arc::new(view)) }
        }))
    }
}

impl ArrowFile {
    #[allow(unsafe_code)]
    pub fn open(bytes: Arc<[u8]>, projection: Option<Vec<usize>>) -> Result<Self> {
        let pointer = std::ptr::NonNull::from(&*bytes).cast::<u8>();
        let length = bytes.len();
        // SAFETY: the owner holds the immutable slice at this address until the last Buffer is dropped.
        let buffer = unsafe { Buffer::from_custom_allocation(pointer, length, Arc::new(bytes)) };
        Self::from_buffer(buffer, projection)
    }

    pub fn from_buffer(buffer: Buffer, projection: Option<Vec<usize>>) -> Result<Self> {
        let mut reader = BufferedReader { buffer, position: 0 };
        let layout = inspect_file(&mut reader)?;
        Self::from_inspected_buffer(reader.buffer, projection, layout)
    }

    pub fn from_inspected_buffer(buffer: Buffer, projection: Option<Vec<usize>>, layout: FileLayout) -> Result<Self> {
        Self::open_inspected(Box::new(BufferedReader { buffer, position: 0 }), projection, layout)
    }

    pub fn from_reader(mut reader: impl Read + Seek + Send + 'static, projection: Option<Vec<usize>>) -> Result<Self> {
        let layout = inspect_file(&mut reader)?;
        Self::from_inspected_reader(reader, projection, layout)
    }

    /// Offers retained bytes for record blocks. Returned bytes own their allocation charge.
    ///
    /// # Safety
    /// The reader and every supplied view must expose the same immutable file bytes.
    #[cfg(test)]
    #[allow(unsafe_code)]
    pub unsafe fn from_reader_with_retained_ranges<R: Read + Seek + Send + 'static>(
        mut reader: R, projection: Option<Vec<usize>>,
        mut retain: impl FnMut(Range<u64>) -> Option<Bytes> + Send + 'static,
    ) -> Result<Self> {
        let layout = inspect_file(&mut reader)?;
        // SAFETY: the callback has the same immutable-byte requirement as this method.
        unsafe { Self::from_inspected_reader_with_retained_ranges(reader, projection, layout, move |_, range| Ok(retain(range))) }
    }

    /// Opens an inspected file with optional retained record blocks. Returned bytes own their allocation charge.
    ///
    /// # Safety
    /// The layout, reader, and every supplied view must describe the same immutable file bytes.
    #[allow(unsafe_code)]
    pub unsafe fn from_inspected_reader_with_retained_ranges<R: Read + Seek + Send + 'static>(
        reader: R, projection: Option<Vec<usize>>, layout: FileLayout,
        retain: impl FnMut(&mut R, Range<u64>) -> Result<Option<Bytes>> + Send + 'static,
    ) -> Result<Self> {
        Self::open_inspected(Box::new(RangeReader { reader: StreamReader(reader), retain }), projection, layout)
    }

    /// The layout must describe this immutable reader, as returned by `inspect_file`.
    /// The caller retains a decoding reservation through this reader and every returned buffer or schema.
    pub fn from_inspected_reader(reader: impl Read + Seek + Send + 'static, projection: Option<Vec<usize>>, layout: FileLayout) -> Result<Self> {
        Self::open_inspected(Box::new(StreamReader(reader)), projection, layout)
    }

    fn open_inspected(mut reader: Box<dyn RetainedReader>, projection: Option<Vec<usize>>, layout: FileLayout) -> Result<Self> {
        let footer = read_footer_place(reader.as_mut())?;
        reader.seek(SeekFrom::Start(footer.start)).map_err(read_error)?;
        let mut bytes = vec![0; usize::try_from(footer.end - footer.start).map_err(invalid)?];
        reader.read_exact(&mut bytes).map_err(read_error)?;
        let pages = PageDecoder::from_footer(&bytes, footer.start, projection)?;
        Self::open_pages(reader, pages, layout)
    }

    pub(super) fn from_copy_file<R: Read + Seek + Send + 'static>(
        reader: R, footer: rtdb_arrow_ipc::Footer<'_>, data_end: u64, layout: FileLayout,
        retain: Option<impl FnMut(Range<u64>) -> Option<Bytes> + Send + 'static>,
    ) -> Result<Self> {
        let pages = PageDecoder::from_parsed_footer(footer, data_end, None)?;
        let reader = StreamReader(reader);
        match retain {
            Some(mut retain) => Self::open_pages(
                Box::new(RangeReader { reader, retain: move |_: &mut R, range| Ok(retain(range)) }), pages, layout,
            ),
            None => Self::open_pages(Box::new(reader), pages, layout),
        }
    }

    fn open_pages(mut reader: Box<dyn RetainedReader>, mut pages: PageDecoder, layout: FileLayout) -> Result<Self> {
        for index in 0..pages.dictionary_count() {
            let block = *pages.dictionary(index)?;
            let bytes = read_block(reader.as_mut(), &block, false)?;
            pages.load_dictionary(index, bytes)?;
        }
        Ok(Self { reader, pages, next_page: 0, encoded_page_sizes: layout.page_encoded_bytes, page_decoding_bounds: layout.page_decoding_bounds, published: None })
    }

    pub fn schema(&self) -> SchemaRef {
        self.pages.event_projection.as_ref().map_or_else(|| self.pages.schema(), |projection| Arc::clone(&projection.schema))
    }

    /// Selects event headers, the document ID, and the named direct children of the put struct.
    #[cfg(test)]
    pub fn project_event_payload(&mut self, columns: &[String]) {
        self.pages.project_event_payload(columns);
    }
    pub fn page_count(&self) -> usize { self.pages.blocks.len() }

    /// Holds every page read from here on to the digest `directory` records of it. `footer` is the directory's own copy of
    /// the file's footer. A file whose footer names another schema or other blocks is refused.
    pub fn hold_to(&mut self, directory: &PageDirectory, footer: &PageDecoder, memory: &Arc<MemoryBudget>) -> Result<()> {
        if !read_step::directory_matches_footer(
            self.pages.source_schema == footer.source_schema,
            self.pages.version == footer.version,
            self.pages.blocks == footer.blocks,
            self.pages.dictionaries == footer.dictionaries,
            footer.blocks.len(),
            directory.digests().len(),
        ) {
            return Err(crate::errors::CORRUPT_PAGE_DIRECTORY.because("Arrow file differs from its published page directory"));
        }
        let charge = memory.reserve(allocation_mul(directory.digests().len(), FRAME_DIGEST_LEN)?)?;
        self.published = Some(PublishedFrames { digests: directory.digests().to_vec(), _charge: charge });
        Ok(())
    }

    fn verify(&self, page: usize, bytes: &[u8]) -> Result<()> {
        self.published.as_ref().map_or(Ok(()), |published| verify_frame(&published.digests, page, bytes))
    }

    /// Encoded metadata and body bytes; compressed pages can require a larger decoded allocation.
    #[cfg(test)]
    pub fn encoded_page_size(&self, page: usize) -> Result<usize> {
        self.encoded_page_sizes.get(page).copied().ok_or_else(|| invalid("Arrow page exceeds its file"))
    }

    /// Reserve before reading the page and retain the charge through the returned buffers' lifetime.
    pub fn page_allocation_bound(&self, page: usize) -> Result<usize> {
        let bound = self.page_decoding_bounds.get(page).copied().ok_or_else(|| invalid("Arrow page exceeds its file"))?;
        self.pages.account_for_repeated_columns(bound)
    }

    /// Returned batches retain their buffers independently of this reader.
    /// The bytes of the file that hold `page`, which `read_page` reads and nothing else.
    pub fn page_range(&self, page: usize) -> Result<std::ops::Range<u64>> {
        self.pages.page_range(page)
    }

    pub fn read_page(&mut self, page: usize) -> Result<RecordBatch> {
        let buffer = read_block(self.reader.as_mut(), self.pages.block(page)?, true)?;
        self.verify(page, &buffer)?;
        let batch = self.pages.decode_file_page(page, buffer)?;
        self.next_page = page + 1;
        Ok(batch)
    }

    /// Reads an event page with only the requested children of its put leg.
    pub fn read_event_page(&mut self, page: usize, put_columns: &[String]) -> Result<RecordBatch> {
        let buffer = read_block(self.reader.as_mut(), self.pages.block(page)?, true)?;
        self.verify(page, &buffer)?;
        let batch = self.pages.decode_event_page(page, buffer, put_columns)?;
        self.next_page = page + 1;
        Ok(batch)
    }

    /// Funds newly read wire bytes and the selected decode independently.
    /// Existing retained ranges must carry their reader's allocation charge.
    // arrow-flow-scope: rtdb.event.projected
    pub fn read_event_page_reserved(
        &mut self, page: usize, put_columns: &[String], memory: &Arc<MemoryBudget>,
    ) -> Result<(RecordBatch, Arc<MemoryReservation>)> {
        let range = self.pages.page_range(page)?;
        let start = usize::try_from(range.start).map_err(invalid)?;
        let end = usize::try_from(range.end).map_err(invalid)?;
        let wire = match self.reader.block_slice(start..end, true, FILE_BLOCK_ALIGNMENT)? {
            Some(buffer) => {
                // arrow-flow: rtdb.event.projected/wire-slice stored-page retained-ipc borrow event-page retained - | Slice a page from storage backing already held by its reader.
                buffer
            }
            None => {
                let charge = memory.reserve(allocation_add(end - start, 2 * BLOCK_ALIGNMENT)?)?;
                // arrow-flow: rtdb.event.projected/wire-read stored-page retained-ipc read event-page required read_block_copy | Read the range when the reader cannot lend it.
                let buffer = read_block_copy(self.reader.as_mut(), self.pages.block(page)?, range)?;
                FundedAllocation::adopt_buffer(&buffer, charge, None).0
            }
        };
        self.verify(page, &wire)?;
        // arrow-flow: rtdb.event.projected/selected retained-ipc decoded-page decode event-page required decode_projected_buffer_reserved | Decode an admitted projection when the record supports the requested columns.
        let (batch, charge) = match self.pages.decode_projected_buffer_reserved(
            page, &wire, PageProjection::PutColumns(put_columns), |bytes| memory.reserve(bytes),
        )? {
            ProjectionAttempt::Selected(batch, charge) => (batch, charge),
            ProjectionAttempt::Fallback(_) => {
                let charge = memory.reserve(self.pages.full_page_decode_bound(page, &wire)?)?;
                // arrow-flow: rtdb.event.projected/full-page retained-ipc decoded-page decode event-page candidate decode_page | Decode the full page after projection planning declines.
                let batch = self.pages.decode_page(page, wire)?;
                (batch, charge)
            }
        };
        self.next_page = page + 1;
        Ok((batch, charge))
    }
    // arrow-flow-end

}

struct ColumnProjection {
    input_columns: Vec<usize>,
    output_columns: Option<Vec<usize>>,
}

impl ColumnProjection {
    fn prepare(source: &SchemaRef, requested: Option<Vec<usize>>) -> Result<(SchemaRef, Option<Self>)> {
        let Some(requested) = requested else { return Ok((Arc::clone(source), None)); };
        let schema = Arc::new(source.project(&requested).map_err(invalid)?);
        let mut positions = BTreeMap::new();
        let mut input_columns = Vec::new();
        let output_columns = requested.iter().map(|&index| {
            *positions.entry(index).or_insert_with(|| {
                let position = input_columns.len();
                input_columns.push(index);
                position
            })
        }).collect::<Vec<_>>();
        let output_columns = (input_columns.len() != requested.len()).then_some(output_columns);
        Ok((schema, Some(Self { input_columns, output_columns })))
    }

    fn is_identity(&self, width: usize) -> bool {
        read_step::projection_is_identity(self.output_columns.is_some(), self.input_columns.iter().copied().eq(0..width))
    }
}

fn restore_projected_columns(batch: RecordBatch, projection: Option<&ColumnProjection>, schema: &SchemaRef) -> Result<RecordBatch> {
    let Some(columns) = projection.and_then(|projection| projection.output_columns.as_deref()) else { return Ok(batch); };
    let columns = columns.iter().map(|&index| Arc::clone(batch.column(index))).collect();
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options).map_err(invalid)
}

pub struct PageDecoder {
    decoder: FileDecoder,
    projection: Option<ColumnProjection>,
    event_projection: Option<event_projection::EventProjection>,
    schema: SchemaRef,
    source_schema: SchemaRef,
    pub(super) decoded_schema: SchemaRef,
    version: rtdb_arrow_ipc::MetadataVersion,
    blocks: Vec<rtdb_arrow_ipc::Block>,
    dictionaries: Vec<rtdb_arrow_ipc::Block>,
}

#[derive(Clone, Copy)]
pub enum PageProjection<'a> {
    Iid,
    PutColumns(&'a [String]),
}

pub(super) enum ProjectionAttempt<G> {
    Selected(RecordBatch, G),
    Fallback(ProjectionFallback),
}

pub(super) enum ProjectionFallback {
    PlanDeclined,
}

impl PageDecoder {
    pub fn from_footer(bytes: &[u8], data_end: u64, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::from_parsed_footer(rtdb_arrow_ipc::root_as_footer(bytes).map_err(invalid)?, data_end, projection)
    }

    fn from_parsed_footer(footer: rtdb_arrow_ipc::Footer<'_>, data_end: u64, projection: Option<Vec<usize>>) -> Result<Self> {
        let ipc_schema = footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?;
        if !ipc_schema.endianness().equals_to_target_endianness() { return Err(invalid("Arrow file endianness differs from the host")); }
        let source_schema = Arc::new(crate::ipc_decimal::decode(ipc_schema)?);
        if read_step::has_event_markers(source_schema.index_of("_iid").is_ok(), source_schema.index_of("op").is_ok()) {
            crate::batch::reject_retired_event_fields(&source_schema)?;
        }
        let decoded = decoded_schema::adapt(&source_schema)?;
        let (schema, projection) = ColumnProjection::prepare(&decoded, projection)?;
        let mut decoder = FileDecoder::new(Arc::clone(&decoded), footer.version());
        if let Some(projection) = &projection { decoder = decoder.with_projection(projection.input_columns.clone()); }
        let blocks: Vec<_> = footer.recordBatches().ok_or_else(|| invalid("Arrow footer has no record-batch inventory"))?.iter().copied().collect();
        let dictionaries: Vec<_> = footer.dictionaries().into_iter().flat_map(|blocks| blocks.iter().copied()).collect();
        for block in blocks.iter().chain(&dictionaries) {
            file_block(block, 8..data_end).map_err(invalid)?;
        }
        Ok(Self { decoder, projection, event_projection: None, schema, source_schema, decoded_schema: decoded, version: footer.version(), blocks, dictionaries })
    }

    pub fn schema(&self) -> SchemaRef { Arc::clone(&self.schema) }

    pub fn page_count(&self) -> usize { self.blocks.len() }

    pub(super) fn block(&self, page: usize) -> Result<&rtdb_arrow_ipc::Block> {
        self.blocks.get(page).ok_or_else(|| invalid(format!("Page {page} is outside its Arrow file")))
    }

    pub fn page_range(&self, page: usize) -> Result<std::ops::Range<u64>> {
        block_range(self.block(page)?)
    }

    pub fn page_metadata_range(&self, page: usize) -> Result<std::ops::Range<u64>> {
        Ok(file_block(self.block(page)?, 0..u64::MAX).map_err(invalid)?.metadata())
    }

    pub fn page_rows(&self, page: usize, metadata: &[u8]) -> Result<usize> {
        let block = self.block(page)?;
        if metadata.len() != usize::try_from(block.metaDataLength()).map_err(invalid)? {
            return Err(invalid("Arrow block differs from its footer length"));
        }
        let message = block_root(metadata)?;
        check_block_message(&message, usize::try_from(block.bodyLength()).map_err(invalid)?, false)?;
        let batch = message.header_as_record_batch().ok_or_else(|| invalid("Arrow file ended before its declared page"))?;
        usize::try_from(batch.length()).map_err(invalid)
    }

    pub fn dictionary_count(&self) -> usize { self.dictionaries.len() }

    fn dictionary(&self, index: usize) -> Result<&rtdb_arrow_ipc::Block> {
        self.dictionaries.get(index).ok_or_else(|| invalid("Dictionary is outside its Arrow file"))
    }

    pub fn dictionary_range(&self, index: usize) -> Result<std::ops::Range<u64>> {
        block_range(self.dictionary(index)?)
    }

    /// A copy of the bytes of `page` that decoding slices without copying them again. [`Self::page_bound`] covers it.
    pub fn own_page(&self, page: usize, bytes: &[u8]) -> Result<Buffer> { copy_block(self.block(page)?, bytes) }

    /// [`Self::own_page`] for a dictionary, which [`Self::dictionary_bound`] covers.
    pub fn own_dictionary(&self, index: usize, bytes: &[u8]) -> Result<Buffer> { copy_block(self.dictionary(index)?, bytes) }

    /// Bounds the decoding of `page`, with a copy of its bytes by [`Self::own_page`].
    pub fn page_bound(&self, page: usize, bytes: &[u8]) -> Result<usize> {
        self.account_for_repeated_columns(block_bound(self.block(page)?, bytes, false)?)
    }

    fn account_for_repeated_columns(&self, bound: usize) -> Result<usize> {
        let width = self.projection.as_ref().and_then(|projection| projection.output_columns.as_ref()).map_or(0, Vec::len);
        allocation_add(bound, allocation_mul(width, size_of::<ArrayRef>())?)
    }

    /// Includes the schema allocations needed when a full page backs a projected query.
    pub fn full_page_decode_bound(&self, page: usize, bytes: &[u8]) -> Result<usize> {
        let body = self.page_bound(page, bytes)?;
        let (schema, _) = rtdb_columnar::ipc::schema_metrics(&self.schema, decoded_schema::MAX_DEPTH)?;
        allocation_add(body, schema)
    }

    pub fn dictionary_bound(&self, index: usize, bytes: &[u8]) -> Result<usize> {
        block_bound(self.dictionary(index)?, bytes, true)
    }

    pub fn load_dictionary(&mut self, index: usize, bytes: Buffer) -> Result<()> {
        let block = *self.dictionary(index)?;
        let bytes = prepare_block(&block, bytes, &self.source_schema, true)?;
        let bytes = align_ipc_block(bytes, usize::try_from(block.metaDataLength()).map_err(invalid)?);
        self.decoder.read_dictionary(&block, &bytes).map_err(invalid)
    }

    pub fn decode_iid_page(&self, page: usize, bytes: Buffer) -> Result<RecordBatch> {
        let iid = self.source_schema.index_of("_iid").map_err(crate::batch::event_arrow_error)?;
        match self.decode_projected_page(page, &bytes, PageProjection::Iid)? {
            Some(batch) => Ok(batch),
            None => self.decode_page(page, bytes)?.project(&[iid]).map_err(invalid),
        }
    }

    pub fn decode_event_page(&self, page: usize, bytes: Buffer, put_columns: &[String]) -> Result<RecordBatch> {
        match self.decode_projected_page(page, &bytes, PageProjection::PutColumns(put_columns))? {
            Some(batch) => Ok(batch),
            None => self.decode_page(page, bytes),
        }
    }

    pub fn narrow_put_projection<'a>(&self, columns: &'a [String]) -> Option<PageProjection<'a>> {
        let DataType::Union(legs, _) = self.decoded_schema.field_with_name("op").ok()?.data_type() else { return None; };
        legs.iter().any(|(_, leg)| leg_narrows_put(leg, columns)).then_some(PageProjection::PutColumns(columns))
    }

    /// Configures `decode_file_page` to select event headers, the document ID, and the named put fields.
    /// The surviving columns keep the order of any file column projection.
    #[cfg(test)]
    pub fn project_event_payload(&mut self, columns: &[String]) {
        if self.dictionary_count() == 0 {
            self.event_projection = if let Some(projection) = &self.projection
                && let Some(output_columns) = &projection.output_columns
            {
                self.decoded_schema.project(&projection.input_columns).ok().and_then(|schema| {
                    event_projection::EventProjection::new(&schema, columns, Some(output_columns))
                })
            } else {
                event_projection::EventProjection::new(&self.schema, columns, None)
            };
        }
    }

    /// Decodes one exact record block using the file's configured event projection.
    /// The caller funds the wire bytes and `page_bound` through use of the batch.
    pub fn decode_file_page(&self, page: usize, bytes: Buffer) -> Result<RecordBatch> {
        let non_identity = self.projection.as_ref().is_some_and(|p| !p.is_identity(self.decoded_schema.fields().len()));
        match read_step::file_page_decode_route(self.event_projection.is_some(), non_identity) {
            FilePageRoute::FullPage => self.decode_page(page, bytes),
            FilePageRoute::SelectDecoded => {
                let Some(projection) = &self.event_projection else { return self.decode_page(page, bytes); };
                projection.select_decoded(&self.decode_unexpanded_page(page, bytes)?)
            }
            FilePageRoute::DirectProjected => self.decode_file_page_direct(page, bytes),
        }
    }

    fn decode_file_page_direct(&self, page: usize, bytes: Buffer) -> Result<RecordBatch> {
        let Some(projection) = &self.event_projection else { return self.decode_page(page, bytes); };
        let block = self.block(page)?;
        let (header, body_start) = block_message(block, &bytes)?;
        let normalized = prepare_block_header(&bytes, header.clone(), body_start, &self.source_schema, false)?;
        let message_bytes = match normalized.as_deref() {
            Some(normalized) => normalized,
            None => within(&bytes, header.clone())?,
        };
        let message = rtdb_arrow_ipc::root_as_message(message_bytes).map_err(invalid)?;
        if self.native(message.version())
            && let Some(batch) = projection.decode(&self.decoded_schema, message, &bytes.slice(body_start), Arc::ptr_eq(&self.schema, &self.decoded_schema))? {
            return Ok(batch);
        }
        projection.select_decoded(&self.decode_prepared_header(block, bytes, header, body_start, normalized)?)
    }

    /// Admits selected decode allocations while `wire` owns the already-funded IPC bytes.
    /// Wide descriptor selections can use a temporary reservation during planning.
    /// `None` leaves full-page admission to the caller.
    pub fn decode_projected_page_reserved<G>(
        &self, page: usize, wire: impl AsRef<[u8]> + Send + 'static, selection: PageProjection<'_>,
        reserve: impl FnMut(usize) -> Result<G>,
    ) -> Result<Option<(RecordBatch, G)>> {
        let wire = Buffer::from(Bytes::from_owner(wire));
        Ok(match self.decode_projected_buffer_reserved(page, &wire, selection, reserve)? {
            ProjectionAttempt::Selected(batch, grant) => Some((batch, grant)),
            ProjectionAttempt::Fallback(_) => None,
        })
    }

    pub(super) fn decode_projected_buffer_reserved<G>(
        &self, page: usize, bytes: &Buffer, selection: PageProjection<'_>,
        mut reserve: impl FnMut(usize) -> Result<G>,
    ) -> Result<ProjectionAttempt<G>> {
        let indices = self.projection_indices(selection)?;
        let (batch, version, body) = self.projected_block(page, bytes)?;
        let body = bytes.slice(body);
        let Some(plan) = projection::prepare(&body, batch, &self.decoded_schema, version,
            |_, field| selection.field(field), projection::Preparation::Measure, &mut reserve)?
            .filter(|plan| !plan.declines(self.native(version))) else {
            return Ok(ProjectionAttempt::Fallback(ProjectionFallback::PlanDeclined));
        };
        let charge = reserve(plan.bound)?;
        let _workspace = (plan.workspace != 0).then(|| reserve(plan.workspace)).transpose()?;
        let batch = self.decode_projection(&plan, version, selection, indices.as_ref().map(|indices| indices.as_slice()))?;
        Ok(ProjectionAttempt::Selected(batch, charge))
    }

    /// `None` where only the full decoder reads the page.
    fn decode_projected_page(&self, page: usize, bytes: &Buffer, selection: PageProjection<'_>) -> Result<Option<RecordBatch>> {
        let indices = self.projection_indices(selection)?;
        let (batch, version, body) = self.projected_block(page, bytes)?;
        let body = bytes.slice(body);
        let Some(plan) = projection::prepare(&body, batch, &self.decoded_schema, version,
            |_, field| selection.field(field), projection::Preparation::ReadPage, |_| Ok(()))?
            .filter(|plan| !plan.declines(self.native(version))) else { return Ok(None) };
        self.decode_projection(&plan, version, selection, indices.as_ref().map(|indices| indices.as_slice())).map(Some)
    }

    fn native(&self, version: rtdb_arrow_ipc::MetadataVersion) -> bool {
        read_step::version_is_native(version == self.version, self.version == rtdb_arrow_ipc::MetadataVersion::V1)
    }

    fn projection_indices(&self, selection: PageProjection<'_>) -> Result<Option<[usize; 1]>> {
        if !matches!(selection, PageProjection::Iid) { return Ok(None); }
        let iid = self.source_schema.index_of("_iid").map_err(crate::batch::event_arrow_error)?;
        Ok(Some([iid]))
    }

    fn decode_projection<G>(
        &self, plan: &projection::Plan<'_, G>, version: rtdb_arrow_ipc::MetadataVersion,
        selection: PageProjection<'_>, indices: Option<&[usize]>,
    ) -> Result<RecordBatch> {
        plan.decode(self.native(version), &self.decoded_schema, indices,
            |nested| selection.output_schema(&self.decoded_schema, nested), None)
    }

    fn projected_block<'a>(&self, page: usize, bytes: &'a [u8]) -> Result<(rtdb_arrow_ipc::RecordBatch<'a>, rtdb_arrow_ipc::MetadataVersion, usize)> {
        let block = self.block(page)?;
        let (header, metadata_end) = block_message(block, bytes)?;
        let message = rtdb_arrow_ipc::root_as_message(within(bytes, header)?).map_err(invalid)?;
        check_block_message(&message, bytes.len() - metadata_end, false)?;
        let batch = message.header_as_record_batch().ok_or_else(|| invalid("Arrow file ended before its declared page"))?;
        Ok((batch, message.version(), metadata_end))
    }

    pub fn decode_page(&self, page: usize, bytes: Buffer) -> Result<RecordBatch> {
        restore_projected_columns(self.decode_unexpanded_page(page, bytes)?, self.projection.as_ref(), &self.schema)
    }

    fn decode_unexpanded_page(&self, page: usize, bytes: Buffer) -> Result<RecordBatch> {
        let block = self.block(page)?;
        let (header, body_start) = block_message(block, &bytes)?;
        let normalized = prepare_block_header(&bytes, header.clone(), body_start, &self.source_schema, false)?;
        self.decode_prepared_header(block, bytes, header, body_start, normalized)
    }

    fn decode_prepared_header(
        &self, block: &rtdb_arrow_ipc::Block, bytes: Buffer, header: Range<usize>, body_start: usize,
        normalized: Option<Vec<u8>>,
    ) -> Result<RecordBatch> {
        match read_step::normalized_header_route(normalized.is_some(), self.dictionaries.is_empty()) {
            NormalizedHeaderRoute::UseOriginal => self.decode_prepared(block, bytes),
            NormalizedHeaderRoute::DirectZeroCopy => {
                let Some(normalized) = normalized else { return self.decode_prepared(block, bytes); };
                // Normalize only the small metadata header so aligned body buffers stay zero-copy slices of `bytes`.
                let message = rtdb_arrow_ipc::root_as_message(&normalized).map_err(invalid)?;
                if !self.native(message.version()) {
                    return Err(invalid("Could not read IPC message as metadata versions mismatch"));
                }
                let record_batch = message.header_as_record_batch().ok_or_else(|| invalid("Arrow file ended before its declared page"))?;
                let body = align_ipc_body(bytes.slice(body_start));
                let projection = self.projection.as_ref().map(|projection| projection.input_columns.as_slice());
                rtdb_arrow_ipc::reader::read_record_batch(
                    &body, record_batch, Arc::clone(&self.decoded_schema), &Default::default(), projection, &message.version(),
                ).map_err(invalid)
            }
            NormalizedHeaderRoute::RewriteHeader => {
                let Some(normalized) = normalized else { return self.decode_prepared(block, bytes); };
                self.decode_prepared(block, with_header(bytes, header, &normalized)?)
            }
        }
    }

    fn decode_prepared(&self, block: &rtdb_arrow_ipc::Block, bytes: Buffer) -> Result<RecordBatch> {
        let bytes = align_ipc_block(bytes, usize::try_from(block.metaDataLength()).map_err(invalid)?);
        self.decoder.read_record_batch(block, &bytes).map_err(invalid)?.ok_or_else(|| invalid("Arrow file ended before its declared page"))
    }
}

/// The place of a file's footer, read from the file's end.
pub(super) fn read_footer_place(reader: &mut (impl Read + Seek + ?Sized)) -> Result<Range<u64>> {
    let length = reader.seek(SeekFrom::End(0)).map_err(read_error)?;
    let at = length.checked_sub(TAIL_BYTES as u64).ok_or_else(|| invalid(TailFault::Short))?;
    reader.seek(SeekFrom::Start(at)).map_err(read_error)?;
    let mut tail = [0; TAIL_BYTES];
    reader.read_exact(&mut tail).map_err(read_error)?;
    footer_place(length, tail).map_err(invalid)
}

/// Why a footer's block is refused. The reader says it in its own error.
#[derive(Debug)]
pub(crate) enum BlockFault {
    Number(std::num::TryFromIntError),
    Outside,
}

impl std::fmt::Display for BlockFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(error) => error.fmt(f),
            Self::Outside => f.write_str("Arrow block exceeds its file's data region"),
        }
    }
}

/// Where a footer's block lies, once all of it is inside `region` of the file.
pub(crate) fn file_block(block: &rtdb_arrow_ipc::Block, region: Range<u64>) -> std::result::Result<FileBlock, BlockFault> {
    let start = u64::try_from(block.offset()).map_err(BlockFault::Number)?;
    let metadata = u64::try_from(block.metaDataLength()).map_err(BlockFault::Number)?;
    let body = u64::try_from(block.bodyLength()).map_err(BlockFault::Number)?;
    FileBlock::new(start, metadata, body, region).ok_or(BlockFault::Outside)
}

fn block_range(block: &rtdb_arrow_ipc::Block) -> Result<Range<u64>> {
    Ok(file_block(block, 0..u64::MAX).map_err(invalid)?.range())
}

impl Iterator for ArrowFile {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.next_page >= self.page_count() { return None; }
        let page = self.next_page; self.next_page += 1;
        Some(self.read_page(page))
    }
}
/// A file block's body starts a multiple of eight bytes into it, so a block start any wider than this would not make
/// its body so: Arrow realigns a wider buffer per array either way.
const FILE_BLOCK_ALIGNMENT: usize = std::mem::align_of::<u64>();

fn read_block(reader: &mut dyn RetainedReader, block: &rtdb_arrow_ipc::Block, record: bool) -> Result<Buffer> {
    let range = block_range(block)?;
    let start = usize::try_from(range.start).map_err(invalid)?;
    let end = usize::try_from(range.end).map_err(invalid)?;
    if let Some(buffer) = reader.block_slice(start..end, record, FILE_BLOCK_ALIGNMENT)? { return Ok(buffer); }
    read_block_copy(reader, block, range)
}

fn read_block_copy(reader: &mut dyn RetainedReader, block: &rtdb_arrow_ipc::Block, range: Range<u64>) -> Result<Buffer> {
    reader.seek(SeekFrom::Start(range.start)).map_err(read_error)?;
    let body_start = usize::try_from(block.metaDataLength()).map_err(invalid)?;
    own_block(usize::try_from(range.end - range.start).map_err(invalid)?, body_start, |bytes| reader.read_exact(bytes).map_err(read_error))
}

/// A block of `length` bytes that `fill` writes, in an allocation of its own whose body starts aligned `body_start` bytes in.
/// Decoding copies no such block again.
fn own_block(length: usize, body_start: usize, fill: impl FnOnce(&mut [u8]) -> Result<()>) -> Result<Buffer> {
    let padding = lead(body_start, BLOCK_ALIGNMENT);
    let mut owned = MutableBuffer::from_len_zeroed(allocation_add(padding, length)?);
    fill(owned.as_slice_mut().get_mut(padding..).ok_or_else(|| invalid("Arrow place passes the end of its bytes"))?)?;
    Ok(Buffer::from(owned).slice(padding))
}

fn copy_block(block: &rtdb_arrow_ipc::Block, bytes: &[u8]) -> Result<Buffer> {
    own_block(bytes.len(), usize::try_from(block.metaDataLength()).map_err(invalid)?, |owned| {
        owned.copy_from_slice(bytes);
        Ok(())
    })
}

pub(super) fn block_message(block: &rtdb_arrow_ipc::Block, bytes: &[u8]) -> Result<(std::ops::Range<usize>, usize)> {
    let metadata_end = block_cut(block.metaDataLength(), block.bodyLength(), bytes.len())
        .ok_or_else(|| invalid("Arrow block differs from its footer length"))?;
    Ok((block_header(within(bytes, 0..metadata_end)?)?, metadata_end))
}

/// The place of the message in a block's metadata, after its length prefix.
pub(crate) fn block_header(metadata: &[u8]) -> Result<std::ops::Range<usize>> {
    metadata_place(metadata, 0).map_err(|fault| message_fault(fault, "Arrow block header exceeds its metadata"))
}

pub(super) fn block_bound(block: &rtdb_arrow_ipc::Block, bytes: &[u8], dictionary: bool) -> Result<usize> {
    let (header, metadata_end) = block_message(block, bytes)?;
    let message = rtdb_arrow_ipc::root_as_message(within(bytes, header)?).map_err(invalid)?;
    check_block_message(&message, bytes.len() - metadata_end, dictionary)?;
    let body = within(bytes, metadata_end..bytes.len())?;
    block_message_bound(&message, metadata_end, body.len(), |start| compressed_buffer_length(body, start))
}

fn check_block_message(message: &rtdb_arrow_ipc::Message<'_>, body_length: usize, dictionary: bool) -> Result<()> {
    let expected_header = if dictionary {
        message.header_as_dictionary_batch().is_some()
    } else {
        message.header_as_record_batch().is_some()
    };
    if !read_step::block_message_matches(usize::try_from(message.bodyLength()).map_err(invalid)?, body_length, expected_header) {
        return Err(invalid("Arrow block does not match its footer inventory"));
    }
    Ok(())
}

fn prepare_block_header(
    bytes: &[u8], header: Range<usize>, metadata_end: usize, schema: &Schema, dictionary: bool,
) -> Result<Option<Vec<u8>>> {
    let message = rtdb_arrow_ipc::root_as_message(within(bytes, header.clone())?).map_err(invalid)?;
    check_block_message(&message, bytes.len() - metadata_end, dictionary)?;
    let body = within(bytes, metadata_end..bytes.len())?;
    validate_lz4_lengths(&message, body)?;
    let batch = message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch().and_then(|dictionary| dictionary.data()));
    let needs_normalization = batch.and_then(|batch| batch.nodes()).is_some_and(|nodes| nodes.iter().any(|node| node.null_count() < 0));
    if !needs_normalization { return Ok(None); }

    let mut normalized = within(bytes, header)?.to_vec();
    nulls::normalize(&mut normalized, body, schema)?;
    Ok(Some(normalized))
}

fn prepare_block(block: &rtdb_arrow_ipc::Block, bytes: Buffer, schema: &Schema, dictionary: bool) -> Result<Buffer> {
    let (header, metadata_end) = block_message(block, &bytes)?;
    let Some(normalized) = prepare_block_header(&bytes, header.clone(), metadata_end, schema, dictionary)? else {
        return Ok(bytes);
    };
    with_header(bytes, header, &normalized)
}

/// The block with its message header replaced by one of the same length.
fn with_header(bytes: Buffer, header: Range<usize>, normalized: &[u8]) -> Result<Buffer> {
    let mut owned = bytes.into_vec::<u8>().unwrap_or_else(|bytes| bytes.to_vec());
    owned.get_mut(header).filter(|place| place.len() == normalized.len())
        .ok_or_else(|| invalid("Arrow block header exceeds its metadata"))?.copy_from_slice(normalized);
    Ok(Buffer::from(owned))
}

enum StreamInput<R> {
    Reader(R),
    Retained { bytes: Bytes, position: usize },
}

impl<R: Read> StreamInput<R> {
    fn next_message(&mut self, alignment: usize) -> Result<Option<(Cow<'_, [u8]>, Buffer)>> {
        match self {
            Self::Reader(reader) => {
                let Some((metadata, length)) = read_message_header(reader)? else { return Ok(None); };
                Ok(Some((Cow::Owned(metadata), read_message_body(reader, length)?)))
            }
            Self::Retained { bytes, position } => {
                if *position == bytes.len() { return Ok(None); }
                let Some(StreamFrame { header, body, .. }) = stream_message(bytes, position)? else { return Ok(None); };
                let body = slice_retained_stream_body(bytes, body, alignment);
                Ok(Some((Cow::Borrowed(header), body)))
            }
        }
    }
}

#[allow(clippy::disallowed_types, reason = "Arrow's reader takes its dictionaries in this type, which it looks up by id")]
pub struct ArrowStream<R = Cursor<Arc<[u8]>>> {
    input: StreamInput<R>,
    schema: SchemaRef,
    projected: SchemaRef,
    projection: Option<ColumnProjection>,
    dictionaries: std::collections::HashMap<i64, ArrayRef>,
    body_alignment: usize,
    finished: bool,
}

impl ArrowStream<Cursor<Arc<[u8]>>> {
    pub fn open(bytes: Arc<[u8]>, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::from_reader(Cursor::new(bytes), projection)
    }
    /// Decodes one batch at a time from admitted IPC bytes that own their allocation charge.
    /// Decoded buffers may retain the input bytes after the iterator is dropped.
    /// The caller retains the decoder reservation as in [`Self::from_reader`].
    pub fn from_bytes(bytes: Bytes, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::from_input(StreamInput::Retained { bytes, position: 0 }, projection)
    }
}
impl<R: Read> ArrowStream<R> {
    /// The caller reserves schema, dictionaries and the largest decoded message before opening the reader.
    /// Returned buffers and schemas may outlive the reader; retain their reservation until they are released.
    pub fn from_reader(reader: R, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::from_input(StreamInput::Reader(reader), projection)
    }
    fn from_input(mut input: StreamInput<R>, projection: Option<Vec<usize>>) -> Result<Self> {
        let schema = {
            let (metadata, body) = input.next_message(std::mem::align_of::<u128>())?.ok_or_else(|| invalid("Arrow stream has no schema"))?;
            if !body.is_empty() { return Err(invalid("Arrow schema has a body")); }
            decoded_schema::adapt(&Arc::new(read_schema_header(&metadata)?))?
        };
        let (projected, projection) = ColumnProjection::prepare(&schema, projection)?;
        let body_alignment = stream_body_alignment(&schema);
        Ok(Self { input, schema, projected, projection, dictionaries: Default::default(), body_alignment, finished: false })
    }
    pub fn schema(&self) -> SchemaRef { Arc::clone(&self.projected) }
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        while let Some((metadata, body)) = self.input.next_message(self.body_alignment)? {
            check_stated_buffers(&metadata, &body)?;
            let input_columns = self.projection.as_ref().map(|projection| projection.input_columns.as_slice());
            if let Some(batch) = decode_stream_batch(metadata, align_ipc_body(body), &self.schema, &mut self.dictionaries, input_columns)? {
                return restore_projected_columns(batch, self.projection.as_ref(), &self.projected).map(Some);
            }
        }
        Ok(None)
    }
}
impl<R: Read> Iterator for ArrowStream<R> {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.finished { return None; }
        match self.next_batch() { Ok(Some(batch)) => Some(Ok(batch)), Ok(None) => { self.finished = true; None }, Err(error) => { self.finished = true; Some(Err(error)) } }
    }
}

/// The alignment at which every buffer of a stream body with this schema decodes in place, given the eight-byte
/// buffer offsets writers keep.
fn stream_body_alignment(schema: &Schema) -> usize {
    read_step::stream_alignment_for(schema.fields().iter().any(|field| wide(field.data_type())))
}

fn wide(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal128(..) | DataType::Decimal256(..) | DataType::Utf8View | DataType::BinaryView => true,
        DataType::Dictionary(_, values) => wide(values),
        DataType::List(child) | DataType::LargeList(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _)
        | DataType::ListView(child) | DataType::LargeListView(child) => wide(child.data_type()),
        _ => wide_composite(data_type),
    }
}

fn wide_composite(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(fields) => fields.iter().any(|field| wide(field.data_type())),
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| wide(field.data_type())),
        DataType::RunEndEncoded(ends, values) => wide(ends.data_type()) || wide(values.data_type()),
        _ => false,
    }
}

fn leg_narrows_put(leg: &arrow_schema::Field, columns: &[String]) -> bool {
    let (is_struct, has_omitted) = match leg.data_type() {
        DataType::Struct(fields) => (true, fields.iter().any(|field| !columns.contains(field.name()))),
        _ => (false, false),
    };
    read_step::narrow_put_matches(leg.name() == "put", is_struct, has_omitted)
}

fn slice_retained_stream_body(bytes: &Bytes, body: Range<usize>, alignment: usize) -> Buffer {
    if body.is_empty() { return Buffer::default(); }
    let body = bytes.slice(body);
    // Arrow's per-array alignment copies can change the batch's later memory charge.
    match read_step::stream_body_copy_action(false, body.as_ptr().align_offset(alignment)) {
        StreamBodyAction::Empty => Buffer::default(),
        StreamBodyAction::BorrowAligned => Buffer::from(body),
        StreamBodyAction::CopyUnaligned => Buffer::from(body.to_vec()),
    }
}

pub(super) use rtdb_columnar::ipc::framing::{MessagePrefix, read_message_prefix};

/// What is wrong with the place of a message, where `outside` says which part passes the end of its bytes.
pub(super) fn message_fault(fault: MessageFault, outside: &'static str) -> Anomaly {
    invalid(match fault {
        MessageFault::Prefix => "Arrow IPC prefix is truncated",
        MessageFault::Negative => "Arrow message states a negative length",
        MessageFault::Overflow => "Arrow allocation exceeds addressable memory",
        MessageFault::Outside => outside,
    })
}

fn read_message_header(reader: &mut (impl Read + ?Sized)) -> Result<Option<(Vec<u8>, usize)>> {
    let Some(prefix) = read_message_prefix(reader).map_err(invalid)? else { return Ok(None); };
    let length = prefix.metadata_length;
    if length == 0 { return Ok(None); }
    let metadata = read_stated(reader, usize::try_from(length).map_err(invalid)?)?;
    let message = rtdb_arrow_ipc::root_as_message(&metadata).map_err(invalid)?;
    let length = usize::try_from(message.bodyLength()).map_err(invalid)?;
    Ok(Some((metadata, length)))
}

/// The next bytes of a stream that states `length` of them. The caller may not have looked at the stream before, so the
/// memory follows what arrives and not what is stated.
fn read_stated(reader: &mut (impl Read + ?Sized), length: usize) -> Result<Vec<u8>> {
    const FIRST_ROOM: usize = 64 * 1024;
    let mut bytes = Vec::new();
    while bytes.len() < length {
        let held = bytes.len();
        let room = next_room(held, length, FIRST_ROOM);
        bytes.reserve_exact(room);
        bytes.resize(held + room, 0);
        reader.read_exact(bytes.get_mut(held..).unwrap_or_default()).map_err(read_error)?;
    }
    Ok(bytes)
}

/// Each buffer that a record or a dictionary states lies inside the body that came with it, and a compressed one states no
/// more bytes than its own can give. LZ4 is measured by decoding it (`validate_lz4_batch`).
fn check_stated_buffers(metadata: &[u8], body: &[u8]) -> Result<()> {
    let message = rtdb_arrow_ipc::root_as_message(metadata).map_err(invalid)?;
    let Some(batch) = stream_batch_header(&message) else { return Ok(()); };
    let compression = batch.compression();
    let zstd = compression.is_some_and(|compression| compression.codec() == rtdb_arrow_ipc::CompressionType::ZSTD);
    for buffer in batch.buffers().into_iter().flatten() {
        let (span, decoded, decompresses) =
            decoded_buffer_span(buffer, body.len(), compression.is_some(), |start| compressed_buffer_length(body, start))?;
        // The decoded length stands in the first eight bytes of the buffer.
        if !read_step::zstd_buffer_valid(zstd, decompresses, may_decode_to(span.len().saturating_sub(8), decoded)) {
            return Err(invalid("A compressed Arrow buffer states more bytes than it can hold"));
        }
    }
    Ok(())
}

fn read_message_body(reader: &mut (impl Read + ?Sized), length: usize) -> Result<Buffer> {
    let body = read_stated(reader, length)?;
    Ok(if body.is_empty() { Buffer::default() } else { Buffer::from(body) })
}

pub fn read_stream(bytes: Arc<[u8]>) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let reader = ArrowStream::open(bytes, None)?;
    let schema = reader.schema();
    Ok((schema, reader.collect::<Result<Vec<_>>>()?))
}

/// Restores the writer schema of a page read from the same event spill.
/// The caller holds the decoded page and reserves scratch for the retyped descriptors.
pub fn restore_spill_page_schema(batch: &RecordBatch, schema: &SchemaRef) -> Result<Option<RecordBatch>> {
    if decoded_schema::adapt(schema)?.as_ref() != batch.schema_ref().as_ref() { return Ok(None); }
    decoded_schema::with_schema(batch, Arc::clone(schema)).map(Some)
}

/// Applies IPC stream field nullability to an already decoded batch without copying its value buffers.
/// Returns a replacement only when the stream reader would change the schema.
pub fn adapt_stream_batch(batch: &RecordBatch) -> Result<Option<RecordBatch>> { decoded_schema::adapt_batch(batch) }

/// Rebase sliced runs and their enclosing arrays for a native V5 stream layout.
/// Value buffers pass through with their owners; the rebased offsets are funded by the kernel boundary,
/// whose bound is the input's own size, as a rebased offset buffer is never longer than the one it replaces.
#[cfg(test)]
pub fn normalize_native_stream_batch(batch: &FundedBatch, schema: Arc<MemoryReservation>) -> Result<FundedBatch> {
    if decoded_schema::native_stream_ready(batch.as_record_batch()) {
        return Ok(batch.clone().with_schema_reservation(schema));
    }
    let bound = batch.as_record_batch().get_array_memory_size();
    let normalized = rtdb_columnar::kernel::run_bounded_batch(&[batch], bound, schema.budget(), || {
        decoded_schema::normalize_native_stream(batch.as_record_batch())
    })?;
    Ok(normalized.with_schema_reservation(schema))
}

/// Owns a complete IPC stream's decoded schema and independently funded pages.
pub struct OwnedStream {
    pub(super) schema: SchemaRef,
    pub(super) pages: Vec<FundedBatch>,
    pub(super) _schema_reservation: Arc<MemoryReservation>,
}

impl OwnedStream {
    /// The input must end with an IPC end marker. Its allocation belongs to the caller.
    pub fn read(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous(StreamSource::Borrowed(bytes), memory)
    }

    /// Requires a complete IPC stream whose input bytes own their allocation charge.
    pub fn read_bytes(bytes: Bytes, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous(StreamSource::Bytes(&bytes), memory)
    }

    /// The input must end with an IPC end marker.
    /// Decoded arrays can retain the input allocation, so carry its existing charge in the buffer owner.
    pub fn read_buffer(bytes: Buffer, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous(StreamSource::Buffer(&bytes), memory)
    }

    fn read_contiguous(source: StreamSource<'_>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut admission = StreamAdmission::new(memory);
        visit_stream_frames(source.bytes(), true, |frame| admission.push(source, frame))?;
        admission.decode(memory)
    }

    /// Reads a schema-less IPC stream (`[DictionaryBatch*][RecordBatch*][EOS]`) against a pre-resolved `schema`.
    /// The input must end with an IPC end marker. Its allocation belongs to the caller.
    pub fn read_with_schema(bytes: &[u8], schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous_with_schema(StreamSource::Borrowed(bytes), schema, memory)
    }

    /// Reads a schema-less IPC stream (`[DictionaryBatch*][RecordBatch*][EOS]`) against a pre-resolved `schema`.
    /// Decoded arrays can retain the input allocation, so carry its existing charge in the buffer owner.
    pub fn read_buffer_with_schema(bytes: Buffer, schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous_with_schema(StreamSource::Buffer(&bytes), schema, memory)
    }

    fn read_contiguous_with_schema(source: StreamSource<'_>, schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let schema = decoded_schema::adapt(&schema)?;
        let mut admission = StreamAdmission::new_with_schema(memory, &schema);
        visit_stream_frames(source.bytes(), true, |frame| {
            let kind = frame.message.header_type();
            if !read_step::schemaless_frame_allowed(
                kind == rtdb_arrow_ipc::MessageHeader::RecordBatch,
                kind == rtdb_arrow_ipc::MessageHeader::DictionaryBatch,
            ) {
                return Err(invalid("Schema-less Arrow stream requires RecordBatch or DictionaryBatch messages"));
            }
            admission.push(source, frame)
        })?;
        admission.decode_with_schema(schema, memory)
    }

    /// Reads a complete IPC stream with each message held in a separate funded buffer.
    pub fn read_frames(frames: &[Buffer], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let (end, frames) = frames.split_last().ok_or_else(|| invalid("Arrow stream has no end marker"))?;
        let end_bytes = end.as_slice();
        let at = |i: usize| end_bytes.get(i).copied().unwrap_or(0);
        if !read_step::is_stream_end_marker(end_bytes.len(), at(0), at(1), at(2), at(3), at(4), at(5), at(6), at(7)) {
            return Err(invalid("Arrow stream has no end marker"));
        }
        let mut admission = StreamAdmission::new(memory);
        for frame in frames {
            let mut position = 0;
            let parsed = stream_message(frame, &mut position)?
                .ok_or_else(|| invalid("Arrow stream ended before its last frame"))?;
            if position != frame.len() { return Err(invalid("Arrow stream frame contains trailing bytes")); }
            admission.push(StreamSource::Buffer(frame), parsed)?;
        }
        admission.decode(memory)
    }

    /// Borrow the schema under this stream's charge. Owned pages also carry the shared schema charge.
    pub fn schema(&self) -> &SchemaRef { &self.schema }
    pub fn pages(&self) -> &[FundedBatch] { &self.pages }
    pub fn into_pages(self) -> Vec<FundedBatch> { self.pages }
}

#[derive(Clone, Copy)]
pub(super) enum StreamSource<'a> {
    Borrowed(&'a [u8]),
    Bytes(&'a Bytes),
    Buffer(&'a Buffer),
}

impl<'a> StreamSource<'a> {
    pub(super) fn bytes(self) -> &'a [u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Bytes(bytes) => bytes.as_ref(),
            Self::Buffer(bytes) => bytes.as_slice(),
        }
    }

    pub(super) fn needs_copy(self, bytes: &[u8], dense_unions: bool) -> bool {
        let kind = match self {
            Self::Borrowed(_) => StreamSourceKind::Borrowed,
            Self::Bytes(_) => StreamSourceKind::Bytes,
            Self::Buffer(_) => StreamSourceKind::Buffer,
        };
        read_step::stream_source_needs_copy(
            kind,
            bytes.is_empty(),
            dense_unions,
            bytes.as_ptr().align_offset(std::mem::align_of::<u128>()) == 0,
            bytes.as_ptr().align_offset(std::mem::align_of::<i32>()) == 0,
        )
    }

    pub(super) fn body(
        self,
        range: Range<usize>,
        dense_unions: bool,
        grant: &mut MemoryReservation,
    ) -> Result<(Buffer, Option<Arc<FundedAllocation>>)> {
        if range.is_empty() { return Ok((Buffer::default(), None)); }
        let bytes = within(self.bytes(), range.clone())?;
        if self.needs_copy(bytes, dense_unions) {
            let mut backing = grant.split_off(allocation_add(bytes.len(), 256)?)?;
            let body = Buffer::from_slice_ref(bytes);
            sole_grant(&mut backing)?.settle_to(body.capacity())?;
            return Ok(rtdb_columnar::ipc::fund_ipc_body(&body, backing, None));
        }
        let raw = match self {
            Self::Bytes(bytes) => Buffer::from(bytes.slice(range)),
            Self::Buffer(bytes) => bytes.slice_with_length(range.start, range.len()),
            Self::Borrowed(_) => return Err(invalid("A borrowed Arrow body was not copied")),
        };
        let zero = grant.budget().reserve(0)?;
        Ok(rtdb_columnar::ipc::fund_ipc_body(&raw, zero, None))
    }
}

/// Ensures dense union offsets can be read before Arrow aligns the decoded arrays.
pub fn align_ipc_body(body: Buffer) -> Buffer {
    align_ipc_block(body, 0)
}

pub(super) fn ipc_body_aligned(body: &[u8]) -> bool {
    body.as_ptr().align_offset(std::mem::align_of::<i32>()) == 0
}

/// `align_ipc_body` for the body starting `body_start` bytes into a whole IPC block.
pub(super) fn align_ipc_block(block: Buffer, body_start: usize) -> Buffer {
    if block.get(body_start..).is_none_or(ipc_body_aligned) {
        return block;
    }
    let padding = lead(body_start, BLOCK_ALIGNMENT);
    let mut aligned = MutableBuffer::new(padding + block.len());
    aligned.extend_zeros(padding);
    aligned.extend_from_slice(block.as_slice());
    Buffer::from(aligned).slice(padding)
}

#[allow(clippy::disallowed_types, reason = "Arrow's reader takes its dictionaries in this type, which it looks up by id")]
pub(super) fn decode_stream_batch(
    mut metadata: Cow<'_, [u8]>, body: Buffer, schema: &SchemaRef,
    dictionaries: &mut std::collections::HashMap<i64, ArrayRef>, projection: Option<&[usize]>,
) -> Result<Option<RecordBatch>> {
    let message = rtdb_arrow_ipc::root_as_message(&metadata).map_err(invalid)?;
    let message = if stream_batch_needs_normalization(&message, &body)? {
        nulls::normalize(metadata.to_mut(), &body, schema)?;
        rtdb_arrow_ipc::root_as_message(&metadata).map_err(invalid)?
    } else {
        message
    };
    if let Some(batch) = message.header_as_record_batch() {
        return rtdb_arrow_ipc::reader::read_record_batch(&body, batch, Arc::clone(schema), dictionaries, projection, &message.version()).map(Some).map_err(invalid);
    }
    let dictionary = message.header_as_dictionary_batch().ok_or_else(|| invalid("Unexpected Arrow stream message"))?;
    rtdb_arrow_ipc::reader::read_dictionary(&body, dictionary, schema, dictionaries, &message.version()).map_err(invalid)?;
    Ok(None)
}

pub(super) fn stream_batch_header<'a>(message: &rtdb_arrow_ipc::Message<'a>) -> Option<rtdb_arrow_ipc::RecordBatch<'a>> {
    message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch().and_then(|dictionary| dictionary.data()))
}

pub(super) fn stream_batch_needs_normalization(message: &rtdb_arrow_ipc::Message<'_>, body: &[u8]) -> Result<bool> {
    let Some(batch) = stream_batch_header(message) else { return Ok(false); };
    validate_lz4_batch(batch, body)?;
    let nodes = batch.nodes().ok_or_else(|| invalid("Arrow batch has no field nodes"))?;
    Ok(nodes.iter().any(|node| node.null_count() < 0))
}

/// Repairs legacy null counts in a record or dictionary message header.
/// The caller preflights the frame and reserves the header copy and codec workspace.
pub(super) fn normalize_message_null_counts(header: &[u8], body: &[u8], schema: &Schema) -> Result<Vec<u8>> {
    let original = rtdb_arrow_ipc::root_as_message(header).map_err(invalid)?;
    let mut normalized = header.to_vec();
    nulls::normalize(&mut normalized, body, schema)?;
    revalidate_normalized_message(original, &normalized)?;
    Ok(normalized)
}

pub(super) fn revalidate_normalized_message<'a>(original: rtdb_arrow_ipc::Message<'_>, metadata: &'a [u8]) -> Result<rtdb_arrow_ipc::Message<'a>> {
    let normalized = rtdb_arrow_ipc::root_as_message(metadata).map_err(invalid)?;
    let changed = || invalid("Arrow null-count normalization changed the admitted batch layout");
    let before = stream_batch_header(&original).ok_or_else(changed)?;
    let after = stream_batch_header(&normalized).ok_or_else(changed)?;
    let compression = |batch: rtdb_arrow_ipc::RecordBatch<'_>| batch.compression().map(|value| (value.method(), value.codec()));
    let dictionary = |message: rtdb_arrow_ipc::Message<'_>| message.header_as_dictionary_batch().map(|value| (value.id(), value.isDelta()));
    if !read_step::normalized_layout_preserved(
        original.version() == normalized.version(),
        original.header_type() == normalized.header_type(),
        original.bodyLength() == normalized.bodyLength(),
        dictionary(original) == dictionary(normalized),
        before.length() == after.length(),
        compression(before) == compression(after),
        before.buffers().into_iter().flatten().eq(after.buffers().into_iter().flatten()),
        before.nodes().into_iter().flatten().map(|node| node.length())
            .eq(after.nodes().into_iter().flatten().map(|node| node.length())),
        before.variadicBufferCounts().into_iter().flatten().eq(after.variadicBufferCounts().into_iter().flatten()),
    ) {
        return Err(changed());
    }
    Ok(normalized)
}

pub fn read_schema_message(bytes: &[u8]) -> Result<Schema> {
    crate::ipc_decimal::decode(schema_message_metadata(bytes)?)
}

/// Decodes an unframed IPC Schema message with full-width decimal scales.
/// The caller reserves metadata scratch before calling this function.
pub fn read_schema_header(bytes: &[u8]) -> Result<Schema> {
    decode_schema_message(rtdb_arrow_ipc::root_as_message(bytes).map_err(invalid)?)
}

pub(super) fn decode_schema_message(message: rtdb_arrow_ipc::Message<'_>) -> Result<Schema> {
    crate::ipc_decimal::decode(message.header_as_schema().ok_or_else(|| invalid("Arrow message has no schema"))?)
}

/// Checks external decimal precision, bit width, endianness and reserved metadata recursively.
/// Every signed 32-bit scale is accepted; coefficients and other Arrow kinds are checked by their readers.
pub fn validate_decimal_metadata(schema: rtdb_arrow_ipc::Schema<'_>) -> Result<()> {
    crate::ipc_decimal::validate(schema)
}

pub(super) fn schema_message_metadata(bytes: &[u8]) -> Result<rtdb_arrow_ipc::Schema<'_>> {
    let place = metadata_place(bytes, 0).map_err(|fault| message_fault(fault, "Arrow schema message is truncated"))?;
    rtdb_arrow_ipc::root_as_message(within(bytes, place)?).map_err(invalid)?.header_as_schema().ok_or_else(|| invalid("Arrow message has no schema"))
}

