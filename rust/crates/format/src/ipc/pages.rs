//! The page layout of a stored object (IDEAL §5): where its pages start and end, and the column chunks within each.
//!
//! A page is the unit of encryption, statistics, compression and rewrite.
//! An Arrow IPC file's pages are its own: the schema prefix, each dictionary and record-batch block, and the footer.
//! Within a record-batch page, each top-level column's buffers are one chunk, so that a column opens under its own key.
//! The writer selects this pager explicitly, so a malformed Arrow file is refused before sealing.

use std::{io::SeekFrom, ops::Range};

use arrow_schema::{DataType, Field};
use rtdb_storage_encoding::page_layout::{Chunk, ChunkOf, PageLayout, Paging, ReadSeek, invalid};
use rtdb_value::error::{Anomaly, Result};

use rtdb_ipc::{arrow_tail::{TAIL_BYTES, footer_place, tail_start}, column_shape::ColumnShape, file_block, file_block::FileBlock};

use super::page_cut;

#[path = "pages_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod pages_step;

const ARROW_MAGIC: &[u8; 6] = b"ARROW1";

/// Cuts an Arrow IPC file at its schema, dictionary, record-batch and footer boundaries.
pub struct ArrowFile;

pub const ARROW_FILE: ArrowFile = ArrowFile;

impl Paging for ArrowFile {
    fn layout(&self, reader: &mut dyn ReadSeek, length: u64) -> Result<PageLayout> {
        arrow_pages(reader, length).map_err(|error| {
            Anomaly::from_code(crate::errors::UNPARSEABLE_ARROW_FILE, format!("An object declared an Arrow IPC file does not parse as one: {error}"))
        })
    }
}

/// The chunks of `length` bytes of `of`.
fn push_span(chunks: &mut Vec<Chunk>, of: ChunkOf, length: u64) {
    chunks.extend(page_cut::chunk_lengths(length).into_iter().map(|length| Chunk { length, of }));
}

fn page_of(length: u64) -> Vec<Chunk> {
    let mut chunks = Vec::new();
    push_span(&mut chunks, ChunkOf::Page, length);
    with_a_chunk(chunks)
}

/// A page without bytes has one chunk of no length.
fn with_a_chunk(mut chunks: Vec<Chunk>) -> Vec<Chunk> {
    if pages_step::lacks_chunk(chunks.len()) { chunks.push(Chunk { length: 0, of: ChunkOf::Page }); }
    chunks
}

fn read_at(reader: &mut dyn ReadSeek, at: u64, length: usize) -> Result<Vec<u8>> {
    reader.seek(SeekFrom::Start(at)).map_err(invalid)?;
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes).map_err(invalid)?;
    Ok(bytes)
}

/// The pages of an Arrow IPC file, refusing bytes that are not one.
fn arrow_pages(reader: &mut dyn ReadSeek, length: u64) -> Result<PageLayout> {
    let place = footer_range(reader, length)?;
    let footer_bytes = read_at(reader, place.start, usize::try_from(place.end - place.start).map_err(invalid)?)?;
    let footer = rtdb_arrow_ipc::root_as_footer(&footer_bytes).map_err(invalid)?;
    let schema = rtdb_arrow_ipc::convert::checked_schema(footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?).map_err(invalid)?;
    let blocks = footer_blocks(footer, place.start)?;
    let places: Vec<(u64, u64)> = blocks.iter().map(|(block, _)| (block.range().start, block.range().end)).collect();
    // The schema prefix, a gap between blocks and the footer are pages of their own.
    let pieces = page_cut::cut_file(&places, length).ok_or_else(|| invalid("Arrow blocks overlap"))?;
    let mut pages = Vec::with_capacity(pieces.len());
    for (block, length) in pieces {
        pages.push(page_chunks(reader, &schema.fields, block.and_then(|block| blocks.get(block)), length)?);
    }
    PageLayout::new(pages)
}

/// Where the footer of an Arrow IPC file stands, after a check of the magics at its two ends.
fn footer_range(reader: &mut dyn ReadSeek, length: u64) -> Result<Range<u64>> {
    if !pages_step::holds_frame(length) { return Err(invalid("Arrow file shorter than its magic and footer length")); }
    if &read_at(reader, 0, 6)?[..] != ARROW_MAGIC { return Err(invalid("Arrow file has no leading magic")); }
    let at = tail_start(length, TAIL_BYTES as u64).ok_or_else(|| invalid("Arrow tail"))?;
    let tail: [u8; TAIL_BYTES] = read_at(reader, at, TAIL_BYTES)?.try_into().map_err(|_| invalid("Arrow tail"))?;
    footer_place(length, tail).map_err(invalid)
}

/// The blocks that a footer names, by their place in the file, each with whether it holds a record batch.
fn footer_blocks(footer: rtdb_arrow_ipc::Footer<'_>, footer_start: u64) -> Result<Vec<(FileBlock, bool)>> {
    let mut blocks: Vec<(FileBlock, bool)> = footer.dictionaries().into_iter().flatten().map(|block| (block, false))
        .chain(footer.recordBatches().into_iter().flatten().map(|block| (block, true)))
        .map(|(block, record)| Ok((file_block(block, 0..footer_start).map_err(invalid)?, record)))
        .collect::<Result<_>>()?;
    blocks.sort_unstable();
    Ok(blocks)
}

/// The chunks of a page of `length` bytes, by column where it is a record batch that divides so.
fn page_chunks(
    reader: &mut dyn ReadSeek, fields: &arrow_schema::Fields, block: Option<&(FileBlock, bool)>, length: u64,
) -> Result<Vec<Chunk>> {
    let columns = match block {
        Some((block, true)) => column_spans(reader, fields, block)?,
        _ => None,
    };
    Ok(columns.unwrap_or_else(|| page_of(length)))
}

/// How many IPC buffers a field of `data_type` writes, its children's included; `None` for a type this layout does not
/// chunk by column.
fn buffers(data_type: &DataType) -> Option<usize> {
    let own = match ColumnShape::of(data_type).ok()? {
        ColumnShape::Views | ColumnShape::ListViews => return None,
        shape => shape.buffers(false, 0)?,
    };
    pages_step::summed(own, buffers_below(data_type)?)
}

fn buffers_below(data_type: &DataType) -> Option<usize> {
    match data_type {
        DataType::List(child) | DataType::LargeList(child) | DataType::Map(child, _) | DataType::FixedSizeList(child, _) =>
            buffers(child.data_type()),
        DataType::Struct(fields) => children(fields.iter().map(|field| field.as_ref())),
        DataType::Union(fields, _) => children(fields.iter().map(|(_, field)| field.as_ref())),
        DataType::RunEndEncoded(ends, values) => pages_step::summed(buffers(ends.data_type())?, buffers(values.data_type())?),
        _ => Some(0),
    }
}

fn children<'a>(fields: impl Iterator<Item = &'a Field>) -> Option<usize> {
    let counts: Option<Vec<usize>> = fields.map(|field| buffers(field.data_type())).collect();
    pages_step::total_buffers(&counts?)
}

/// The chunks of one record-batch page: its metadata and any bytes before the first column's buffers, then each
/// top-level column's buffers with the padding after them. `None` where the message's buffers do not divide by column.
fn column_spans(
    reader: &mut dyn ReadSeek, fields: &arrow_schema::Fields, block: &FileBlock,
) -> Result<Option<Vec<Chunk>>> {
    let (metadata, body) = (block.metadata_length(), block.body_length());
    let bytes = read_at(reader, block.metadata().start, usize::try_from(metadata).map_err(invalid)?)?;
    let message = rtdb_ipc::block_root(&bytes)?;
    let Some(batch) = message.header_as_record_batch() else { return Ok(None) };
    let Some(spans) = batch.buffers() else { return Ok(None) };
    let Some(counts) = column_buffers(fields, spans.len()) else { return Ok(None) };
    let starts = column_starts(&counts, |index| {
        let span = spans.get(index);
        (span.offset(), span.length())
    })?;
    let Some(pieces) = page_cut::cut_record(metadata, body, &starts) else { return Ok(None) };
    column_chunks(pieces).map(Some)
}

/// How many buffers each field has in a message that lists `listed` of them.
fn column_buffers(fields: &arrow_schema::Fields, listed: usize) -> Option<Vec<usize>> {
    let counts = fields.iter().map(|field| buffers(field.data_type())).collect::<Option<Vec<usize>>>()?;
    pages_step::divides_by_column(pages_step::total_buffers(&counts), listed, fields.len()).then_some(counts)
}

/// Each column's first buffer offset within the body; a column without bytes starts where the next does.
/// `span` answers the offset and the length of a buffer.
fn column_starts(counts: &[usize], span: impl Fn(usize) -> (i64, i64)) -> Result<Vec<Option<u64>>> {
    let mut starts = Vec::with_capacity(counts.len());
    let mut buffer = 0;
    for count in counts {
        let end = pages_step::summed(buffer, *count).ok_or_else(|| invalid("Arrow message has too many buffers"))?;
        let first = (buffer..end).map(&span).find(|(_, length)| pages_step::holds_bytes(*length));
        starts.push(first.map(|(offset, _)| u64::try_from(offset)).transpose().map_err(invalid)?);
        buffer = end;
    }
    Ok(starts)
}

fn column_chunks(pieces: Vec<page_cut::Piece>) -> Result<Vec<Chunk>> {
    let mut chunks = Vec::with_capacity(pieces.len());
    for (column, length) in pieces {
        let of = match column {
            Some(column) => ChunkOf::Column(
                pages_step::column_number(column).ok_or_else(|| invalid("Arrow message has too many columns"))?,
            ),
            None => ChunkOf::Page,
        };
        push_span(&mut chunks, of, length);
    }
    Ok(with_a_chunk(chunks))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::Schema;

    use rtdb_storage_encoding::page_layout::FIXED;

    use super::*;

    fn arrow_file(batches: usize) -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ]));
        let mut bytes = Vec::new();
        let mut writer = rtdb_arrow_ipc::writer::FileWriter::try_new(&mut bytes, &schema).unwrap();
        for batch in 0..batches {
            let a: ArrayRef = Arc::new(Int64Array::from_iter_values((0..100).map(|row| row + batch as i64)));
            let b: ArrayRef = Arc::new(StringArray::from_iter_values((0..100).map(|row| format!("value {row}"))));
            writer.write(&RecordBatch::try_new(Arc::clone(&schema), vec![a, b]).unwrap()).unwrap();
        }
        writer.finish().unwrap();
        drop(writer);
        bytes
    }

    #[test]
    fn prepared_blocks_require_an_exact_start_and_take_the_first_matching_page() {
        use pages_step::prepared_page;
        let starts = [0, 8, 8, u64::MAX];
        assert_eq!(prepared_page(&[], 0), None);
        assert_eq!(prepared_page(&starts, 0), Some(0));
        assert_eq!(prepared_page(&starts, 8), Some(1));
        assert_eq!(prepared_page(&starts, 9), None);
        assert_eq!(prepared_page(&starts, u64::MAX), Some(3));
    }

    #[test]
    fn prepared_blocks_start_pages() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let blocks = [1_i64, 2].map(|value| {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![value]))],
            ).unwrap();
            let mut frame = Vec::new();
            let (metadata, body) = rtdb_ipc::canonical::encode_record_batch(
                &schema, &batch, &rtdb_budget::memory::MemoryBudget::new(1 << 20), &mut frame,
            ).unwrap();
            (frame, metadata, body)
        });
        let (bytes, pages) = super::super::write_prepared_file(&schema, &blocks).unwrap();
        let layout = ARROW_FILE.layout_bytes(&bytes).unwrap();
        assert_eq!(pages, [1, 2]);
        assert_eq!(layout.page_count(), 4);
        for (page, (frame, _, _)) in pages.into_iter().zip(&blocks) {
            let (preceding, rest) = layout.pages().split_at(page as usize);
            let start: usize = preceding.iter().flatten().map(|chunk| chunk.length as usize).sum();
            let length: usize = rest[0].iter().map(|chunk| chunk.length as usize).sum();
            assert_eq!(&bytes[start..start + length], frame);
        }
    }

    #[test]
    fn an_arrow_files_pages_are_its_schema_its_batches_and_its_footer_and_each_column_is_a_chunk() {
        let bytes = arrow_file(3);
        let layout = ARROW_FILE.layout_bytes(&bytes).unwrap();
        assert_eq!(layout.page_count(), 1 + 3 + 1, "the schema prefix, three batches and the footer");
        assert_eq!(layout.length(), bytes.len() as u64, "the pages tile the file");
        for page in &layout.pages()[1..4] {
            let kinds: Vec<ChunkOf> = page.iter().map(|chunk| chunk.of).collect();
            assert_eq!(kinds, [ChunkOf::Page, ChunkOf::Column(0), ChunkOf::Column(1)], "{page:?}");
        }
        assert!(layout.pages()[0].iter().chain(&layout.pages()[4]).all(|chunk| chunk.of == ChunkOf::Page));
    }

    #[test]
    fn fixed_paging_leaves_arrow_bytes_opaque() {
        let arrow = arrow_file(3);
        assert_eq!(FIXED.layout_bytes(&arrow).unwrap(), PageLayout::fixed(arrow.len() as u64));
    }

    #[test]
    fn an_arrow_file_with_a_truncated_or_corrupt_footer_is_refused() {
        let refused = |bytes: &[u8]| matches!(ARROW_FILE.layout_bytes(bytes),
            Err(error) if error.code.name == "rtdb.format/unparseable-arrow-file");
        let file = arrow_file(1);
        assert!(refused(&file[..file.len() - 1]), "a file cut short loses its trailing magic");
        let mut footer = file.clone();
        let footer_length = i32::from_le_bytes(file[file.len() - 10..file.len() - 6].try_into().unwrap()) as usize;
        let end = footer.len() - 10;
        footer[end - footer_length..end].fill(0xff);
        assert!(refused(&footer), "a footer that is not a flatbuffer");
        let mut length = file.clone();
        let at = length.len() - 10;
        length[at..at + 4].copy_from_slice(&i32::MAX.to_le_bytes());
        assert!(refused(&length), "a footer longer than its file");
        assert!(refused(&[7; 64]), "bytes that are no Arrow file");
        assert!(refused(&[]), "an empty object");
    }

    #[test]
    fn structural_paging_accepts_unchanged_extents_with_invalid_utf8() {
        use arrow_buffer::Buffer;
        use std::io::Cursor;

        let bytes = arrow_file(1);
        let layout = ARROW_FILE.layout_bytes(&bytes).unwrap();
        let mut malformed = bytes.clone();
        let value = b"value 47";
        let start = malformed.windows(value.len()).position(|bytes| bytes == value).unwrap();
        malformed[start] = 0xff;
        assert_eq!(ARROW_FILE.layout_bytes(&malformed).unwrap(), layout);

        let mut retained = super::super::ArrowFile::from_buffer(Buffer::from_vec(malformed.clone()), None).unwrap();
        let mut copied = super::super::ArrowFile::from_reader(Cursor::new(malformed.clone()), None).unwrap();
        for file in [&mut retained, &mut copied] {
            let error = file.read_page(0).unwrap_err();
            assert_eq!(error.code, rtdb_columnar::errors::INVALID_ARROW);
        }
        let mut projected = super::super::ArrowFile::from_buffer(Buffer::from_vec(malformed), Some(vec![0])).unwrap();
        let page = projected.read_page(0).unwrap();
        assert_eq!(page.num_columns(), 1);
        assert_eq!(page.schema_ref().field(0).name(), "a");
        let values = page.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(values.values().iter().copied().eq(0..100));
    }
}
