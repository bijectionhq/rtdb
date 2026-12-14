//! The page layout of a stored object (IDEAL §5): where its pages start and end, and the column chunks within each.
//!
//! A page is the unit of encryption, statistics, compression and rewrite.
//! An Arrow IPC file's pages are its own: the schema prefix, each dictionary and record-batch block, and the footer.
//! Within a record-batch page, each top-level column's buffers are one chunk, so that a column opens under its own key.
//! The writer selects this pager explicitly, so a malformed Arrow file is refused before sealing.

use std::io::SeekFrom;

use arrow_schema::{DataType, Field, UnionMode};
use rtdb_seal::layout::{Chunk, ChunkOf, PageLayout, Paging, ReadSeek};
use rtdb_value::error::{Anomaly, Result};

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

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_seal::errors::PAGE_LAYOUT, message.to_string())
}

/// Splits `[start, end)` into chunks of at most `u32::MAX` bytes of `of`.
fn push_span(chunks: &mut Vec<Chunk>, of: ChunkOf, length: u64) {
    let mut left = length;
    while left > 0 {
        let take = left.min(u64::from(u32::MAX));
        chunks.push(Chunk { length: take as u32, of });
        left -= take;
    }
}

fn page_of(length: u64) -> Vec<Chunk> {
    let mut chunks = Vec::new();
    push_span(&mut chunks, ChunkOf::Page, length);
    if chunks.is_empty() { chunks.push(Chunk { length: 0, of: ChunkOf::Page }); }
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
    if length < 2 * 8 + 10 { return Err(invalid("Arrow file shorter than its magic and footer length")); }
    if &read_at(reader, 0, 6)?[..] != ARROW_MAGIC { return Err(invalid("Arrow file has no leading magic")); }
    let tail: [u8; 10] = read_at(reader, length - 10, 10)?.try_into().map_err(|_| invalid("Arrow tail"))?;
    if &tail[4..] != ARROW_MAGIC { return Err(invalid("Arrow file has no trailing magic")); }
    let footer_length = u64::try_from(i32::from_le_bytes(tail[..4].try_into().map_err(invalid)?)).map_err(invalid)?;
    let footer_start = length.checked_sub(10 + footer_length).ok_or_else(|| invalid("Arrow footer exceeds its file"))?;
    let footer_bytes = read_at(reader, footer_start, usize::try_from(footer_length).map_err(invalid)?)?;
    let footer = arrow_ipc::root_as_footer(&footer_bytes).map_err(invalid)?;
    let schema = arrow_ipc::convert::fb_to_schema(footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?);
    let mut blocks: Vec<(u64, u64, u64, bool)> = footer.dictionaries().into_iter().flatten().map(|block| (block, false))
        .chain(footer.recordBatches().into_iter().flatten().map(|block| (block, true)))
        .map(|(block, record)| Ok((
            u64::try_from(block.offset()).map_err(invalid)?,
            u64::try_from(block.metaDataLength()).map_err(invalid)?,
            u64::try_from(block.bodyLength()).map_err(invalid)?,
            record,
        )))
        .collect::<Result<_>>()?;
    blocks.sort_unstable();
    let mut pages = Vec::new();
    let mut at = 0;
    for (offset, metadata, body, record) in blocks {
        let end = offset.checked_add(metadata).and_then(|end| end.checked_add(body)).ok_or_else(|| invalid("Arrow block overflows"))?;
        if offset < at || end > footer_start { return Err(invalid("Arrow blocks overlap or pass the footer")); }
        // The schema prefix, or a gap between blocks, is a page of its own.
        if offset > at { pages.push(page_of(offset - at)); }
        let columns = if record { column_spans(reader, &schema.fields, offset, metadata, body)? } else { None };
        pages.push(match columns {
            Some(chunks) => chunks,
            None => page_of(end - offset),
        });
        at = end;
    }
    pages.push(page_of(length - at));
    PageLayout::new(pages)
}

/// How many IPC buffers a field of `data_type` writes, its children's included; `None` for a type this layout does not
/// chunk by column.
fn buffers(data_type: &DataType) -> Option<usize> {
    Some(match data_type {
        DataType::Null => 0,
        DataType::Utf8 | DataType::Binary | DataType::LargeUtf8 | DataType::LargeBinary => 3,
        DataType::List(child) | DataType::LargeList(child) | DataType::Map(child, _) => 2 + buffers(child.data_type())?,
        DataType::FixedSizeList(child, _) => 1 + buffers(child.data_type())?,
        DataType::Struct(fields) => 1 + children(fields.iter().map(|field| field.as_ref()))?,
        DataType::Union(fields, UnionMode::Sparse) => 1 + children(fields.iter().map(|(_, field)| field.as_ref()))?,
        DataType::Union(fields, UnionMode::Dense) => 2 + children(fields.iter().map(|(_, field)| field.as_ref()))?,
        DataType::RunEndEncoded(ends, values) => buffers(ends.data_type())? + buffers(values.data_type())?,
        DataType::Utf8View | DataType::BinaryView | DataType::ListView(_) | DataType::LargeListView(_) => return None,
        _ => 2,
    })
}

fn children<'a>(fields: impl Iterator<Item = &'a Field>) -> Option<usize> {
    fields.map(|field| buffers(field.data_type())).sum()
}

/// The chunks of one record-batch page: its metadata and any bytes before the first column's buffers, then each
/// top-level column's buffers with the padding after them. `None` where the message's buffers do not divide by column.
fn column_spans(
    reader: &mut dyn ReadSeek, fields: &arrow_schema::Fields, offset: u64, metadata: u64, body: u64,
) -> Result<Option<Vec<Chunk>>> {
    let bytes = read_at(reader, offset, usize::try_from(metadata).map_err(invalid)?)?;
    let mut prefix = 0;
    let word = |at: &mut usize| -> Result<i32> {
        let value = bytes.get(*at..*at + 4).ok_or_else(|| invalid("Arrow message prefix"))?;
        *at += 4;
        Ok(i32::from_le_bytes(value.try_into().map_err(invalid)?))
    };
    let mut header_length = word(&mut prefix)?;
    if header_length == -1 { header_length = word(&mut prefix)?; }
    let header_end = prefix + usize::try_from(header_length).map_err(invalid)?;
    let message = arrow_ipc::root_as_message(bytes.get(prefix..header_end).ok_or_else(|| invalid("Arrow message header"))?)
        .map_err(invalid)?;
    let Some(batch) = message.header_as_record_batch() else { return Ok(None) };
    let Some(spans) = batch.buffers() else { return Ok(None) };
    let counts: Option<Vec<usize>> = fields.iter().map(|field| buffers(field.data_type())).collect();
    let Some(counts) = counts else { return Ok(None) };
    if counts.iter().sum::<usize>() != spans.len() || fields.len() > usize::from(u16::MAX) { return Ok(None); }
    // Each column's first buffer offset within the body; a column without bytes starts where the next does.
    let mut starts = Vec::with_capacity(counts.len());
    let mut buffer = 0;
    for count in &counts {
        let first = (buffer..buffer + count).map(|index| spans.get(index)).find(|span| span.length() > 0);
        starts.push(first.map(|span| u64::try_from(span.offset())).transpose().map_err(invalid)?);
        buffer += count;
    }
    let mut chunks = Vec::new();
    let mut cursor = 0u64;
    let mut open = ChunkOf::Page;
    for (column, start) in starts.into_iter().enumerate() {
        let Some(start) = start else { continue };
        if start < cursor || start > body { return Ok(None); }
        let length = if open == ChunkOf::Page { metadata + start } else { start - cursor };
        push_span(&mut chunks, open, length);
        cursor = start;
        open = ChunkOf::Column(u16::try_from(column).map_err(invalid)?);
    }
    let length = if open == ChunkOf::Page { metadata + body } else { body - cursor };
    push_span(&mut chunks, open, length);
    if chunks.is_empty() { chunks.push(Chunk { length: 0, of: ChunkOf::Page }); }
    Ok(Some(chunks))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::Schema;

    use rtdb_seal::layout::FIXED;

    use super::*;

    fn arrow_file(batches: usize) -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ]));
        let mut bytes = Vec::new();
        let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut bytes, &schema).unwrap();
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
    fn prepared_blocks_start_pages() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let blocks = [1_i64, 2].map(|value| {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![value]))],
            ).unwrap();
            let mut frame = Vec::new();
            let (metadata, body) = super::super::canonical::encode_record_batch(&schema, &batch, &mut frame).unwrap();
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
