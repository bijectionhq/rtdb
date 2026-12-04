//! The page layout of a stored object (IDEAL §5): where its pages start and end, and the column chunks within each.
//!
//! A page is the unit of encryption, statistics, compression and rewrite.
//! An Arrow IPC file's pages are its own: the schema prefix, each dictionary and record-batch block, and the footer.
//! Within a record-batch page, each top-level column's buffers are one chunk, so that a column opens under its own key.
//! Any other object is cut into pages of [`FIXED_PAGE_BYTES`], each one chunk.
//! Which of the two an object is, its writer declares as its [`ObjectForm`]: the bytes are never sniffed, so an Arrow
//! file whose footer does not parse is refused rather than laid out in pages its blocks cut across.

use std::io::{Read, Seek, SeekFrom};

use arrow_schema::{DataType, Field, UnionMode};
use rtdb_types::{Anomaly, Result};

/// The page length of an object that is not a columnar file.
pub const FIXED_PAGE_BYTES: u64 = 64 * 1024;

const ARROW_MAGIC: &[u8; 6] = b"ARROW1";

/// What its writer declares an object to be, which decides how it is laid out in pages.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ObjectForm {
    /// An Arrow IPC file, laid out in its own blocks.
    ArrowIpc,
    /// Any other bytes, laid out in fixed pages.
    Opaque,
}

/// What a chunk holds: the bytes of its page outside any column, or top-level column `ordinal`'s buffers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ChunkOf {
    Page,
    Column(u16),
}

/// One chunk of a page: a contiguous run of plaintext.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub length: u32,
    pub of: ChunkOf,
}

/// The pages of one object, in order, each a non-empty list of chunks that together tile the object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageLayout {
    pages: Vec<Vec<Chunk>>,
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("rtdb.format/page-layout", message.to_string())
}

impl PageLayout {
    /// The pages of `plaintext`, laid out as `form`. An Arrow IPC file that does not parse is refused.
    pub fn of(form: ObjectForm, plaintext: &[u8]) -> Result<Self> {
        Self::of_reader(form, &mut std::io::Cursor::new(plaintext), plaintext.len() as u64)
    }

    /// The pages of the `length` bytes `reader` holds, laid out as `form`; leaves `reader` anywhere.
    /// An Arrow IPC file that does not parse is refused.
    pub fn of_reader(form: ObjectForm, reader: &mut (impl Read + Seek), length: u64) -> Result<Self> {
        match form {
            ObjectForm::ArrowIpc => arrow_pages(reader, length).map_err(|error| Anomaly::incorrect(
                "rtdb.format/unparseable-arrow-file", format!("An object declared an Arrow IPC file does not parse as one: {error}"))),
            ObjectForm::Opaque => Ok(Self::fixed(length)),
        }
    }

    /// `length` bytes in pages of [`FIXED_PAGE_BYTES`]; an empty object has one empty page.
    pub fn fixed(length: u64) -> Self {
        let mut pages = Vec::new();
        let mut at = 0;
        while at < length {
            let page = (length - at).min(FIXED_PAGE_BYTES);
            pages.push(vec![Chunk { length: page as u32, of: ChunkOf::Page }]);
            at += page;
        }
        if pages.is_empty() { pages.push(vec![Chunk { length: 0, of: ChunkOf::Page }]); }
        Self { pages }
    }

    /// A layout of the given pages, refusing an empty one or an empty page.
    pub fn new(pages: Vec<Vec<Chunk>>) -> Result<Self> {
        if pages.is_empty() || pages.iter().any(Vec::is_empty) { return Err(invalid("A page layout has an empty page")); }
        Ok(Self { pages })
    }

    pub fn pages(&self) -> &[Vec<Chunk>] { &self.pages }

    pub fn page_count(&self) -> usize { self.pages.len() }

    pub fn chunk_count(&self) -> usize { self.pages.iter().map(Vec::len).sum() }

    /// The plaintext length the layout tiles.
    pub fn length(&self) -> u64 { self.pages.iter().flatten().map(|chunk| u64::from(chunk.length)).sum() }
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

fn read_at(reader: &mut (impl Read + Seek), at: u64, length: usize) -> Result<Vec<u8>> {
    reader.seek(SeekFrom::Start(at)).map_err(invalid)?;
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes).map_err(invalid)?;
    Ok(bytes)
}

/// The pages of an Arrow IPC file, refusing bytes that are not one.
fn arrow_pages(reader: &mut (impl Read + Seek), length: u64) -> Result<PageLayout> {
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
    Ok(PageLayout { pages })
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
    reader: &mut (impl Read + Seek), fields: &arrow_schema::Fields, offset: u64, metadata: u64, body: u64,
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
    fn an_arrow_files_pages_are_its_schema_its_batches_and_its_footer_and_each_column_is_a_chunk() {
        let bytes = arrow_file(3);
        let layout = PageLayout::of(ObjectForm::ArrowIpc, &bytes).unwrap();
        assert_eq!(layout.page_count(), 1 + 3 + 1, "the schema prefix, three batches and the footer");
        assert_eq!(layout.length(), bytes.len() as u64, "the pages tile the file");
        for page in &layout.pages()[1..4] {
            let kinds: Vec<ChunkOf> = page.iter().map(|chunk| chunk.of).collect();
            assert_eq!(kinds, [ChunkOf::Page, ChunkOf::Column(0), ChunkOf::Column(1)], "{page:?}");
        }
        assert!(layout.pages()[0].iter().chain(&layout.pages()[4]).all(|chunk| chunk.of == ChunkOf::Page));
    }

    #[test]
    fn an_opaque_object_is_cut_into_fixed_pages_even_when_it_holds_an_arrow_file() {
        let bytes = vec![7; FIXED_PAGE_BYTES as usize * 2 + 1];
        let layout = PageLayout::of(ObjectForm::Opaque, &bytes).unwrap();
        assert_eq!(layout.page_count(), 3);
        assert_eq!(layout.length(), bytes.len() as u64);
        assert_eq!(PageLayout::of(ObjectForm::Opaque, &[]).unwrap().pages(), [vec![Chunk { length: 0, of: ChunkOf::Page }]]);
        let arrow = arrow_file(3);
        assert_eq!(PageLayout::of(ObjectForm::Opaque, &arrow).unwrap(), PageLayout::fixed(arrow.len() as u64));
    }

    #[test]
    fn an_arrow_file_with_a_truncated_or_corrupt_footer_is_refused() {
        let refused = |bytes: &[u8]| matches!(PageLayout::of(ObjectForm::ArrowIpc, bytes),
            Err(error) if error.code == "rtdb.format/unparseable-arrow-file");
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
}
