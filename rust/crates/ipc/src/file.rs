//! The blocks of an Arrow IPC file and the decoding of its pages.
//!
//! What a page means is not known here. The files of events decode theirs above this module (`rtdb_format::ipc`).

use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{Buffer, MutableBuffer};
use arrow_schema::{Schema, SchemaRef};
use bytes::Bytes;
use rtdb_arrow_ipc::reader::FileDecoder;
use rtdb_columnar::ipc::message_place::{block_cut, lead, metadata_place};
use rtdb_value::error::Result;

use super::{
    admission::{
        allocation_add, allocation_mul, block_message_bound, compressed_buffer_length, validate_lz4_lengths,
    },
    allocation::BLOCK_ALIGNMENT,
    arrow_tail::{TAIL_BYTES, TailFault, footer_place},
    block_root,
    column_projection::ColumnProjection,
    decoded_schema,
    file_block::FileBlock,
    invalid, nulls,
    read::{align_ipc_block, align_ipc_body, message_fault},
    read_error,
    read_step::{self, NormalizedHeaderRoute},
    within,
};

/// The bytes of a file, some of whose blocks the reader can lend instead of copying them.
pub trait RetainedReader: Read + Seek + Send {
    /// The bytes of `range` as the reader holds them, or `None` where they are to be read.
    fn block_slice(&mut self, _range: Range<usize>, _record: bool, _alignment: usize) -> Result<Option<Buffer>> { Ok(None) }
}

/// A reader that lends nothing.
pub struct StreamReader<R>(pub R);
impl<R: Read> Read for StreamReader<R> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> { self.0.read(bytes) }
}
impl<R: Seek> Seek for StreamReader<R> {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> { self.0.seek(position) }
}
impl<R: Read + Seek + Send> RetainedReader for StreamReader<R> {}

/// A reader whose record blocks `retain` may lend.
pub struct RangeReader<R, F> {
    pub reader: StreamReader<R>,
    pub retain: F,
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

/// The footer of an Arrow file and the decoder of its dictionary and record blocks. It reads no file: the caller gives the
/// bytes of a block.
pub struct FilePages {
    decoder: FileDecoder,
    projection: Option<ColumnProjection>,
    schema: SchemaRef,
    source_schema: SchemaRef,
    decoded_schema: SchemaRef,
    version: rtdb_arrow_ipc::MetadataVersion,
    blocks: Vec<rtdb_arrow_ipc::Block>,
    dictionaries: Vec<rtdb_arrow_ipc::Block>,
}

impl FilePages {
    pub fn from_parsed_footer(footer: rtdb_arrow_ipc::Footer<'_>, data_end: u64, projection: Option<Vec<usize>>) -> Result<Self> {
        let ipc_schema = footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?;
        if !ipc_schema.endianness().equals_to_target_endianness() { return Err(invalid("Arrow file endianness differs from the host")); }
        let source_schema = Arc::new(crate::decimal::decode(ipc_schema)?);
        let decoded = decoded_schema::adapt(&source_schema)?;
        let (schema, projection) = ColumnProjection::prepare(&decoded, projection)?;
        let mut decoder = FileDecoder::new(Arc::clone(&decoded), footer.version());
        if let Some(projection) = &projection { decoder = decoder.with_projection(projection.input_columns.clone()); }
        let blocks: Vec<_> = footer.recordBatches().ok_or_else(|| invalid("Arrow footer has no record-batch inventory"))?.iter().copied().collect();
        let dictionaries: Vec<_> = footer.dictionaries().into_iter().flat_map(|blocks| blocks.iter().copied()).collect();
        for block in blocks.iter().chain(&dictionaries) {
            file_block(block, 8..data_end).map_err(invalid)?;
        }
        Ok(Self { decoder, projection, schema, source_schema, decoded_schema: decoded, version: footer.version(), blocks, dictionaries })
    }

    pub fn schema(&self) -> SchemaRef { Arc::clone(&self.schema) }

    /// The schema that the footer states.
    pub fn source_schema(&self) -> &SchemaRef { &self.source_schema }

    /// The schema of the pages that the decoder gives before any projection.
    pub fn decoded_schema(&self) -> &SchemaRef { &self.decoded_schema }

    /// The columns that the decoder was asked for, where it was asked for fewer than all or in another order.
    pub fn projection(&self) -> Option<&ColumnProjection> { self.projection.as_ref() }

    pub fn version(&self) -> rtdb_arrow_ipc::MetadataVersion { self.version }

    pub fn blocks(&self) -> &[rtdb_arrow_ipc::Block] { &self.blocks }

    pub fn dictionaries(&self) -> &[rtdb_arrow_ipc::Block] { &self.dictionaries }

    pub fn page_count(&self) -> usize { self.blocks.len() }

    pub fn block(&self, page: usize) -> Result<&rtdb_arrow_ipc::Block> {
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

    pub fn dictionary(&self, index: usize) -> Result<&rtdb_arrow_ipc::Block> {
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

    pub fn account_for_repeated_columns(&self, bound: usize) -> Result<usize> {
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

    /// Reads and loads every dictionary of the file.
    pub fn read_dictionaries(&mut self, reader: &mut dyn RetainedReader) -> Result<()> {
        for index in 0..self.dictionary_count() {
            let bytes = read_block(reader, self.dictionary(index)?, false)?;
            self.load_dictionary(index, bytes)?;
        }
        Ok(())
    }

    pub fn load_dictionary(&mut self, index: usize, bytes: Buffer) -> Result<()> {
        let block = *self.dictionary(index)?;
        let bytes = prepare_block(&block, bytes, &self.source_schema, true)?;
        let bytes = align_ipc_block(bytes, usize::try_from(block.metaDataLength()).map_err(invalid)?);
        self.decoder.read_dictionary(&block, &bytes).map_err(invalid)
    }

    /// Whether a page of this metadata version is read under the version of the footer.
    pub fn native(&self, version: rtdb_arrow_ipc::MetadataVersion) -> bool {
        read_step::version_is_native(version == self.version, self.version == rtdb_arrow_ipc::MetadataVersion::V1)
    }

    pub fn decode_page(&self, page: usize, bytes: Buffer) -> Result<RecordBatch> {
        ColumnProjection::restore(self.projection.as_ref(), self.decode_unexpanded_page(page, bytes)?, &self.schema)
    }

    /// [`Self::decode_page`] with each column once.
    pub fn decode_unexpanded_page(&self, page: usize, bytes: Buffer) -> Result<RecordBatch> {
        let block = self.block(page)?;
        let (header, body_start) = block_message(block, &bytes)?;
        let normalized = prepare_block_header(&bytes, header.clone(), body_start, &self.source_schema, false)?;
        self.decode_prepared_header(block, bytes, header, body_start, normalized)
    }

    /// Decodes a page whose header lies at `header`, under the header `normalized` where its null counts were unknown.
    pub fn decode_prepared_header(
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

    /// The record batch of `page`, its version, and where its body starts.
    pub fn record_block<'a>(&self, page: usize, bytes: &'a [u8]) -> Result<(rtdb_arrow_ipc::RecordBatch<'a>, rtdb_arrow_ipc::MetadataVersion, usize)> {
        let block = self.block(page)?;
        let (header, metadata_end) = block_message(block, bytes)?;
        let message = rtdb_arrow_ipc::root_as_message(within(bytes, header)?).map_err(invalid)?;
        check_block_message(&message, bytes.len() - metadata_end, false)?;
        let batch = message.header_as_record_batch().ok_or_else(|| invalid("Arrow file ended before its declared page"))?;
        Ok((batch, message.version(), metadata_end))
    }
}

/// Reads the pages of an Arrow file in turn.
pub struct FileReader {
    reader: Box<dyn RetainedReader>,
    pages: FilePages,
    next_page: usize,
}

impl FileReader {
    /// A reader of the file whose `footer` was parsed, with its blocks before `data_end`. It loads the dictionaries.
    /// `retain` may lend the bytes of a record block, and must show the bytes of the file.
    pub fn from_footer<R: Read + Seek + Send + 'static>(
        reader: R, footer: rtdb_arrow_ipc::Footer<'_>, data_end: u64,
        retain: Option<impl FnMut(Range<u64>) -> Option<Bytes> + Send + 'static>,
    ) -> Result<Self> {
        let mut pages = FilePages::from_parsed_footer(footer, data_end, None)?;
        let reader = StreamReader(reader);
        let mut reader: Box<dyn RetainedReader> = match retain {
            Some(mut retain) => Box::new(RangeReader { reader, retain: move |_: &mut R, range| Ok(retain(range)) }),
            None => Box::new(reader),
        };
        pages.read_dictionaries(reader.as_mut())?;
        Ok(Self { reader, pages, next_page: 0 })
    }
}

impl Iterator for FileReader {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.next_page >= self.pages.page_count() { return None; }
        let page = self.next_page;
        self.next_page += 1;
        Some(self.pages.block(page).and_then(|block| read_block(self.reader.as_mut(), block, true))
            .and_then(|bytes| self.pages.decode_page(page, bytes)))
    }
}

/// The place of a file's footer, read from the file's end.
pub fn read_footer_place(reader: &mut (impl Read + Seek + ?Sized)) -> Result<Range<u64>> {
    let length = reader.seek(SeekFrom::End(0)).map_err(read_error)?;
    let at = length.checked_sub(TAIL_BYTES as u64).ok_or_else(|| invalid(TailFault::Short))?;
    reader.seek(SeekFrom::Start(at)).map_err(read_error)?;
    let mut tail = [0; TAIL_BYTES];
    reader.read_exact(&mut tail).map_err(read_error)?;
    footer_place(length, tail).map_err(invalid)
}

/// Why a footer's block is refused. The reader says it in its own error.
#[derive(Debug)]
pub enum BlockFault {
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
pub fn file_block(block: &rtdb_arrow_ipc::Block, region: Range<u64>) -> std::result::Result<FileBlock, BlockFault> {
    let start = u64::try_from(block.offset()).map_err(BlockFault::Number)?;
    let metadata = u64::try_from(block.metaDataLength()).map_err(BlockFault::Number)?;
    let body = u64::try_from(block.bodyLength()).map_err(BlockFault::Number)?;
    FileBlock::new(start, metadata, body, region).ok_or(BlockFault::Outside)
}

pub fn block_range(block: &rtdb_arrow_ipc::Block) -> Result<Range<u64>> {
    Ok(file_block(block, 0..u64::MAX).map_err(invalid)?.range())
}

/// A file block's body starts a multiple of eight bytes into it, so a block start any wider than this would not make
/// its body so: Arrow realigns a wider buffer per array either way.
pub const FILE_BLOCK_ALIGNMENT: usize = std::mem::align_of::<u64>();

pub fn read_block(reader: &mut dyn RetainedReader, block: &rtdb_arrow_ipc::Block, record: bool) -> Result<Buffer> {
    let range = block_range(block)?;
    let start = usize::try_from(range.start).map_err(invalid)?;
    let end = usize::try_from(range.end).map_err(invalid)?;
    if let Some(buffer) = reader.block_slice(start..end, record, FILE_BLOCK_ALIGNMENT)? { return Ok(buffer); }
    read_block_copy(reader, block, range)
}

pub fn read_block_copy(reader: &mut dyn RetainedReader, block: &rtdb_arrow_ipc::Block, range: Range<u64>) -> Result<Buffer> {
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

pub fn block_message(block: &rtdb_arrow_ipc::Block, bytes: &[u8]) -> Result<(std::ops::Range<usize>, usize)> {
    let metadata_end = block_cut(block.metaDataLength(), block.bodyLength(), bytes.len())
        .ok_or_else(|| invalid("Arrow block differs from its footer length"))?;
    Ok((block_header(within(bytes, 0..metadata_end)?)?, metadata_end))
}

/// The place of the message in a block's metadata, after its length prefix.
pub fn block_header(metadata: &[u8]) -> Result<std::ops::Range<usize>> {
    metadata_place(metadata, 0).map_err(|fault| message_fault(fault, "Arrow block header exceeds its metadata"))
}

pub fn block_bound(block: &rtdb_arrow_ipc::Block, bytes: &[u8], dictionary: bool) -> Result<usize> {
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

pub fn prepare_block_header(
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
