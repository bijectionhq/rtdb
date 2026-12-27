//! The `rtdb-seal` page layout of a stored Parquet file (`impl Paging for ParquetFile`).
//!
//! Maps Apache Parquet's physical byte layout 1-to-1 onto `PageLayout`:
//! - Page 0: `[0..4]` leading `"PAR1"` magic (`ChunkOf::Page`).
//! - Pages `1..=num_row_groups`: one RTDB page per Parquet Row Group, with each `ColumnChunk`
//!   (ordered by byte offset) emitted as `ChunkOf::Column(col_idx)` and any inter-chunk or
//!   trailing padding gap emitted as `ChunkOf::Page`.
//! - Final page: footer bytes (`FileMetaData` + 4-byte length + `"PAR1"`, including any optional
//!   trailing index bytes after the last Row Group) as `ChunkOf::Page`.
//!
//! Malformed Parquet files are refused before sealing with [`crate::errors::UNPARSEABLE_PARQUET_FILE`].

use std::io::SeekFrom;

use pages_step::Fault;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use rtdb_value::page_layout::{Chunk, ChunkOf, PageLayout, Paging, ReadSeek};
use rtdb_value::errors::PAGE_LAYOUT;
use rtdb_value::error::{Anomaly, Result};

use super::{PARQUET_MAGIC, tail::footer_place};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pages_step;

/// Cuts a Parquet file at its header, Row-Group column chunks, and footer boundaries.
pub struct ParquetFile;

pub const PARQUET_FILE: ParquetFile = ParquetFile;

impl Paging for ParquetFile {
    fn layout(&self, reader: &mut dyn ReadSeek, length: u64) -> Result<PageLayout> {
        parquet_pages(reader, length).map_err(|error| {
            Anomaly::from_code(
                crate::errors::UNPARSEABLE_PARQUET_FILE,
                format!("An object declared a Parquet file does not parse as one: {error}"),
            )
        })
    }
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(PAGE_LAYOUT, message.to_string())
}

/// Splits `length` bytes into chunks of at most `u32::MAX` bytes of `of`.
fn push_span(chunks: &mut Vec<Chunk>, of: ChunkOf, length: u64) {
    let mut left = length;
    while let Some((length, rest)) = pages_step::next_chunk(left) {
        chunks.push(Chunk { length, of });
        left = rest;
    }
}

fn page_of(length: u64) -> Vec<Chunk> {
    let mut chunks = Vec::new();
    push_span(&mut chunks, ChunkOf::Page, length);
    never_empty(chunks)
}

/// A page without bytes still has one chunk.
fn never_empty(mut chunks: Vec<Chunk>) -> Vec<Chunk> {
    if chunks.is_empty() {
        chunks.push(Chunk { length: 0, of: ChunkOf::Page });
    }
    chunks
}

fn read_at(reader: &mut dyn ReadSeek, at: u64, length: usize) -> Result<Vec<u8>> {
    reader.seek(SeekFrom::Start(at)).map_err(invalid)?;
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes).map_err(invalid)?;
    Ok(bytes)
}

fn fault_text(fault: Fault) -> &'static str {
    match fault {
        Fault::NoColumns => "Parquet row group has no columns",
        Fault::TooManyColumns => "Parquet row group exceeds addressable column count",
        Fault::External => "External Parquet column chunk file paths are not supported",
        Fault::NegativeData => "Negative Parquet data page offset",
        Fault::NegativeDictionary => "Negative Parquet dictionary page offset",
        Fault::DictionaryAfterData => "Parquet dictionary page follows data page",
        Fault::NegativeSize => "Negative Parquet column chunk compressed size",
        Fault::Overflow => "Parquet column chunk byte range overflows",
        Fault::OutsideData => "Parquet column chunk falls outside file data bounds",
        Fault::ColumnsOverlap => "Parquet column chunks overlap within a row group",
        Fault::GroupsOverlap => "Parquet row groups overlap or precede the PAR1 header",
    }
}

/// The `(start, end, ordinal)` of one column chunk.
type ColumnSpan = (u64, u64, u16);

/// The `(start, end)` of one Row Group, and its column chunks in the order of their bytes.
type GroupSpan = (u64, u64, Vec<ColumnSpan>);

/// The caller has checked that a `u16` numbers each column.
fn column_span(ordinal: usize, column: &ColumnChunkMetaData, footer_start: u64) -> std::result::Result<ColumnSpan, Fault> {
    let (start, end) = pages_step::chunk_span(
        column.file_path().is_some(), column.data_page_offset(), column.dictionary_page_offset(),
        column.compressed_size(), footer_start,
    )?;
    Ok((start, end, ordinal as u16))
}

fn group_span(group: &RowGroupMetaData, footer_start: u64) -> std::result::Result<GroupSpan, Fault> {
    pages_step::columns_fit(group.num_columns())?;
    let mut columns = group.columns().iter().enumerate()
        .map(|(ordinal, column)| column_span(ordinal, column, footer_start))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    columns.sort_unstable();
    let group_start = columns.first().map(|(start, _, _)| *start).ok_or(Fault::NoColumns)?;
    let group_end = columns.iter()
        .try_fold(group_start, |before, &(start, end, _)| pages_step::next_end(before, start, end))
        .ok_or(Fault::ColumnsOverlap)?;
    Ok((group_start, group_end, columns))
}

fn group_spans(metadata: &ParquetMetaData, footer_start: u64) -> std::result::Result<Vec<GroupSpan>, Fault> {
    let mut groups = metadata.row_groups().iter()
        .map(|group| group_span(group, footer_start))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    groups.sort_unstable_by_key(|(start, end, _)| (*start, *end));
    groups.iter()
        .try_fold(4, |before, &(start, end, _)| pages_step::next_end(before, start, end))
        .ok_or(Fault::GroupsOverlap)?;
    Ok(groups)
}

/// Computes the `(start, end)` byte range of each Row Group and validates column-chunk bounds
/// against `[4..footer_start]`.
pub(crate) fn row_group_column_spans(
    metadata: &ParquetMetaData,
    footer_start: u64,
) -> std::result::Result<Vec<GroupSpan>, &'static str> {
    group_spans(metadata, footer_start).map_err(fault_text)
}

/// Reads a file's footer after checking its two magics. Answers where the footer starts, and what it says.
fn read_footer(reader: &mut dyn ReadSeek, length: u64) -> Result<(u64, ParquetMetaData)> {
    let tail_at = pages_step::tail_at(length)
        .ok_or_else(|| invalid("Parquet file shorter than its header and footer magic"))?;
    if &read_at(reader, 0, 4)?[..] != PARQUET_MAGIC {
        return Err(invalid("Parquet file has no leading PAR1 magic"));
    }
    let tail: [u8; 8] = read_at(reader, tail_at, 8)?
        .try_into()
        .map_err(|_| invalid("Parquet tail"))?;
    let footer = footer_place(length, tail).map_err(invalid)?;
    let footer_bytes = read_at(
        reader,
        footer.start,
        usize::try_from(footer.end - footer.start).map_err(invalid)?,
    )?;
    let metadata = ParquetMetaDataReader::decode_metadata(&footer_bytes).map_err(invalid)?;
    Ok((footer.start, metadata))
}

/// The page of a Row Group, which holds the bytes from `at` to `page_end`.
fn group_page(at: u64, (group_start, _, columns): &GroupSpan, page_end: u64) -> Vec<Chunk> {
    let mut chunks = Vec::with_capacity(columns.len() + 2);
    // Any gap preceding this row group (only possible before RG 0 if non-contiguous) stays in its page.
    push_span(&mut chunks, ChunkOf::Page, pages_step::gap(at, *group_start));
    let mut cursor = *group_start;
    for &(start, end, ordinal) in columns {
        push_span(&mut chunks, ChunkOf::Page, pages_step::gap(cursor, start));
        push_span(&mut chunks, ChunkOf::Column(ordinal), pages_step::gap(start, end));
        cursor = end;
    }
    push_span(&mut chunks, ChunkOf::Page, pages_step::gap(cursor, page_end));
    never_empty(chunks)
}

/// Parses and validates a Parquet file's magic, footer, and Row Group column-chunk boundaries,
/// emitting its `PageLayout`.
fn parquet_pages(reader: &mut dyn ReadSeek, length: u64) -> Result<PageLayout> {
    let (footer_start, metadata) = read_footer(reader, length)?;
    let groups = row_group_column_spans(&metadata, footer_start).map_err(invalid)?;

    let mut pages = Vec::with_capacity(groups.len() + 2);
    // Page 0: leading PAR1 magic (4 bytes).
    pages.push(page_of(4));

    let mut at = 4u64;
    for (idx, group) in groups.iter().enumerate() {
        // Any gap between Row Group `idx` and Row Group `idx + 1` stays inside Page `idx + 1`
        // so Row Group `g` always maps 1-to-1 to RTDB page `g + 1`.
        let page_end = pages_step::page_end(groups.get(idx + 1).map(|(start, _, _)| *start), group.1);
        pages.push(group_page(at, group, page_end));
        at = page_end;
    }

    // Final page: footer bytes (plus any optional index/padding bytes between last Row Group and footer).
    pages.push(page_of(length - at));
    PageLayout::new(pages)
}
