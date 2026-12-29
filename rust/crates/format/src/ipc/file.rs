//! The Arrow files of stored events: their pages under a published directory, and what a read takes of an event page.

use std::io::{Cursor, Read, Seek, SeekFrom};
use std::ops::{Deref, Range};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_schema::{DataType, SchemaRef};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{FundedAllocation, frame_digest::FRAME_DIGEST_LEN};
use rtdb_ipc::{
    admission::{FileLayout, allocation_add, allocation_mul, inspect_file},
    allocation::BLOCK_ALIGNMENT,
    decoded_schema,
    file::{
        FILE_BLOCK_ALIGNMENT, FilePages, RangeReader, RetainedReader, StreamReader, block_message, prepare_block_header,
        read_block, read_block_copy, read_footer_place,
    },
    invalid, read_error, within,
};
use rtdb_value::error::Result;

use super::{event_projection, projection};
use crate::page_directory::{PageDirectory, verify_frame};

#[path = "file_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod file_step;
use file_step::FilePageRoute;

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
    /// Keeps the last `keep` ranges, releasing the bytes of older pages.
    pub fn retain_from(&self, keep: usize) {
        if let Ok(mut ranges) = self.ranges.lock() {
            let drop = file_step::discard_ranges(ranges.len(), keep);
            ranges.drain(..drop);
        }
    }
}
impl Read for SparseFile {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if !file_step::sparse_read_in_bounds(buffer.is_empty(), self.position, self.length) { return Ok(0); }
        let ranges = self.ranges.lock().map_err(|_| std::io::Error::other("Sparse file ranges are poisoned"))?;
        let found = ranges.iter().rev().find_map(|(start, bytes)| {
            let bytes = bytes.as_ref().as_ref();
            let offset = file_step::sparse_offset(*start, bytes.len(), self.position)?;
            bytes.get(offset..)
        });
        let Some(mut bytes) = found else { return Err(std::io::Error::other("Read outside the ranges fetched of a sparse file")) };
        let count = bytes.read(buffer)?;
        self.position += count as u64;
        Ok(count)
    }
}
impl Seek for SparseFile {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        let next = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(offset) => file_step::relative_seek(self.length, offset),
            SeekFrom::Current(offset) => file_step::relative_seek(self.position, offset),
        }.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "Seek outside a sparse file"))?;
        self.position = next;
        Ok(next)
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
    fn block_slice(&mut self, range: Range<usize>, _record: bool, _alignment: usize) -> Result<Option<Buffer>> {
        struct BlockView(Buffer);
        impl AsRef<[u8]> for BlockView {
            fn as_ref(&self) -> &[u8] { self.0.as_slice() }
        }
        Ok(file_step::retained_block_len(range.start, range.end, self.buffer.len()).map(|len| {
            let view = self.buffer.slice_with_length(range.start, len);
            // Report only the block's capacity while retaining the whole file without copying.
            Buffer::from(Bytes::from_owner(BlockView(view)))
        }))
    }
}

#[cfg(test)]
#[test]
fn retained_block_views_end_at_or_before_eof() {
    let mut reader = BufferedReader { buffer: Buffer::from(vec![1u8, 2, 3, 4]), position: 0 };
    let view = reader.block_slice(1..4, true, FILE_BLOCK_ALIGNMENT).unwrap().unwrap();
    assert_eq!(view.as_slice(), &[2, 3, 4]);
    assert!(reader.block_slice(4..4, true, FILE_BLOCK_ALIGNMENT).unwrap().unwrap().is_empty());
    assert!(reader.block_slice(1..5, true, FILE_BLOCK_ALIGNMENT).unwrap().is_none());
    assert_eq!(file_step::retained_block_len(3, 2, 4), None);
}

#[cfg(test)]
#[test]
fn page_inventory_and_iteration_stop_at_the_same_boundary() {
    let sizes = [17, 0];
    assert_eq!(file_step::page_bytes(&sizes, 0), Some(17));
    assert_eq!(file_step::page_bytes(&sizes, 1), Some(0));
    assert_eq!(file_step::advance_page(1, sizes.len()), Some(2));
    assert_eq!(file_step::page_bytes(&sizes, 2), None);
    assert_eq!(file_step::advance_page(2, sizes.len()), None);
    assert_eq!(file_step::advance_page(usize::MAX - 1, usize::MAX), Some(usize::MAX));
    assert_eq!(file_step::advance_page(usize::MAX, usize::MAX), None);
}

impl ArrowFile {
    pub fn open(bytes: Arc<[u8]>, projection: Option<Vec<usize>>) -> Result<Self> {
        Self::from_buffer(Buffer::from(Bytes::from_owner(bytes)), projection)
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

    fn open_pages(mut reader: Box<dyn RetainedReader>, mut pages: PageDecoder, layout: FileLayout) -> Result<Self> {
        pages.pages.read_dictionaries(reader.as_mut())?;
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
    pub fn page_count(&self) -> usize { self.pages.page_count() }

    /// Holds every page read from here on to the digest `directory` records of it. `footer` is the directory's own copy of
    /// the file's footer. A file whose footer names another schema or other blocks is refused.
    pub fn hold_to(&mut self, directory: &PageDirectory, footer: &PageDecoder, memory: &Arc<MemoryBudget>) -> Result<()> {
        if !file_step::directory_matches_footer(
            self.pages.source_schema() == footer.source_schema(),
            self.pages.version() == footer.version(),
            self.pages.blocks() == footer.blocks(),
            self.pages.dictionaries() == footer.dictionaries(),
            footer.page_count(),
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
        file_step::page_bytes(&self.encoded_page_sizes, page).ok_or_else(|| invalid("Arrow page exceeds its file"))
    }

    /// Reserve before reading the page and retain the charge through the returned buffers' lifetime.
    pub fn page_allocation_bound(&self, page: usize) -> Result<usize> {
        let bound = file_step::page_bytes(&self.page_decoding_bounds, page).ok_or_else(|| invalid("Arrow page exceeds its file"))?;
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

impl Iterator for ArrowFile {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        let page = self.next_page;
        self.next_page = file_step::advance_page(page, self.page_count())?;
        Some(self.read_page(page))
    }
}

/// The decoder of a file's pages, which can read an event page in part.
pub struct PageDecoder {
    pages: FilePages,
    event_projection: Option<event_projection::EventProjection>,
}

/// A page is found, bounded and decoded in full as in any Arrow file.
impl Deref for PageDecoder {
    type Target = FilePages;
    fn deref(&self) -> &FilePages { &self.pages }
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
        let footer = rtdb_arrow_ipc::root_as_footer(bytes).map_err(invalid)?;
        let pages = FilePages::from_parsed_footer(footer, data_end, projection)?;
        let source = pages.source_schema();
        if file_step::has_event_markers(source.index_of("_iid").is_ok(), source.index_of("op").is_ok()) {
            crate::batch::reject_retired_event_fields(source)?;
        }
        Ok(Self { pages, event_projection: None })
    }

    pub fn load_dictionary(&mut self, index: usize, bytes: Buffer) -> Result<()> { self.pages.load_dictionary(index, bytes) }

    pub fn decode_iid_page(&self, page: usize, bytes: Buffer) -> Result<RecordBatch> {
        let iid = self.source_schema().index_of("_iid").map_err(crate::batch::event_arrow_error)?;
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
        let DataType::Union(legs, _) = self.decoded_schema().field_with_name("op").ok()?.data_type() else { return None; };
        legs.iter().any(|(_, leg)| leg_narrows_put(leg, columns)).then_some(PageProjection::PutColumns(columns))
    }

    /// Configures `decode_file_page` to select event headers, the document ID, and the named put fields.
    /// The surviving columns keep the order of any file column projection.
    #[cfg(test)]
    pub fn project_event_payload(&mut self, columns: &[String]) {
        if self.dictionary_count() == 0 {
            self.event_projection = if let Some(projection) = self.projection()
                && let Some(output_columns) = &projection.output_columns
            {
                self.decoded_schema().project(&projection.input_columns).ok().and_then(|schema| {
                    event_projection::EventProjection::new(&schema, columns, Some(output_columns))
                })
            } else {
                event_projection::EventProjection::new(&self.schema(), columns, None)
            };
        }
    }

    /// Decodes one exact record block using the file's configured event projection.
    /// The caller funds the wire bytes and `page_bound` through use of the batch.
    pub fn decode_file_page(&self, page: usize, bytes: Buffer) -> Result<RecordBatch> {
        let non_identity = self.projection().is_some_and(|p| !p.is_identity(self.decoded_schema().fields().len()));
        match file_step::file_page_decode_route(self.event_projection.is_some(), non_identity) {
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
        let normalized = prepare_block_header(&bytes, header.clone(), body_start, self.source_schema(), false)?;
        let message_bytes = match normalized.as_deref() {
            Some(normalized) => normalized,
            None => within(&bytes, header.clone())?,
        };
        let message = rtdb_arrow_ipc::root_as_message(message_bytes).map_err(invalid)?;
        if self.native(message.version())
            && let Some(batch) = projection.decode(self.decoded_schema(), message, &bytes.slice(body_start), Arc::ptr_eq(&self.schema(), self.decoded_schema()))? {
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
        let (batch, version, body) = self.pages.record_block(page, bytes)?;
        let body = bytes.slice(body);
        let Some(plan) = projection::prepare(&body, batch, self.decoded_schema(), version,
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
        let (batch, version, body) = self.pages.record_block(page, bytes)?;
        let body = bytes.slice(body);
        let Some(plan) = projection::prepare(&body, batch, self.decoded_schema(), version,
            |_, field| selection.field(field), projection::Preparation::ReadPage, |_| Ok(()))?
            .filter(|plan| !plan.declines(self.native(version))) else { return Ok(None) };
        self.decode_projection(&plan, version, selection, indices.as_ref().map(|indices| indices.as_slice())).map(Some)
    }

    fn projection_indices(&self, selection: PageProjection<'_>) -> Result<Option<[usize; 1]>> {
        if !matches!(selection, PageProjection::Iid) { return Ok(None); }
        let iid = self.source_schema().index_of("_iid").map_err(crate::batch::event_arrow_error)?;
        Ok(Some([iid]))
    }

    fn decode_projection<G>(
        &self, plan: &projection::Plan<'_, G>, version: rtdb_arrow_ipc::MetadataVersion,
        selection: PageProjection<'_>, indices: Option<&[usize]>,
    ) -> Result<RecordBatch> {
        plan.decode(self.native(version), self.decoded_schema(), indices,
            |nested| selection.output_schema(self.decoded_schema(), nested), None)
    }
}

fn leg_narrows_put(leg: &arrow_schema::Field, columns: &[String]) -> bool {
    let (is_struct, has_omitted) = match leg.data_type() {
        DataType::Struct(fields) => (true, fields.iter().any(|field| !columns.contains(field.name()))),
        _ => (false, false),
    };
    file_step::narrow_put_matches(leg.name() == "put", is_struct, has_omitted)
}

/// Restores the writer schema of a page read from the same event spill.
/// The caller holds the decoded page and reserves scratch for the retyped descriptors.
pub fn restore_spill_page_schema(batch: &RecordBatch, schema: &SchemaRef) -> Result<Option<RecordBatch>> {
    if decoded_schema::adapt(schema)?.as_ref() != batch.schema_ref().as_ref() { return Ok(None); }
    decoded_schema::with_schema(batch, Arc::clone(schema)).map(Some)
}
