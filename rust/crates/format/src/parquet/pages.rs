//! The `rtdb-seal` page layout of a stored Parquet file (`impl Paging for ParquetFile`).
//!
//! Maps Apache Parquet's physical byte layout 1-to-1 onto `rtdb-layout::PageLayout`:
//! - Page 0: `[0..4]` leading `"PAR1"` magic (`ChunkOf::Page`).
//! - Pages `1..=num_row_groups`: one RTDB page per Parquet Row Group, with each `ColumnChunk`
//!   (ordered by byte offset) emitted as `ChunkOf::Column(col_idx)` and any inter-chunk or
//!   trailing padding gap emitted as `ChunkOf::Page`.
//! - Final page: footer bytes (`FileMetaData` + 4-byte length + `"PAR1"`, including any optional
//!   trailing index bytes after the last Row Group) as `ChunkOf::Page`.
//!
//! Malformed Parquet files are refused before sealing with [`crate::errors::UNPARSEABLE_PARQUET_FILE`].

use std::io::SeekFrom;

use parquet::file::metadata::ParquetMetaDataReader;
use rtdb_layout::{Chunk, ChunkOf, PageLayout, Paging, ReadSeek, errors::PAGE_LAYOUT};
use rtdb_value::error::{Anomaly, Result};

use super::PARQUET_MAGIC;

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
    while left > 0 {
        let take = left.min(u64::from(u32::MAX));
        chunks.push(Chunk {
            length: take as u32,
            of,
        });
        left -= take;
    }
}

fn page_of(length: u64) -> Vec<Chunk> {
    let mut chunks = Vec::new();
    push_span(&mut chunks, ChunkOf::Page, length);
    if chunks.is_empty() {
        chunks.push(Chunk {
            length: 0,
            of: ChunkOf::Page,
        });
    }
    chunks
}

fn read_at(reader: &mut dyn ReadSeek, at: u64, length: usize) -> Result<Vec<u8>> {
    reader.seek(SeekFrom::Start(at)).map_err(invalid)?;
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes).map_err(invalid)?;
    Ok(bytes)
}

/// Computes the `(start, end)` byte range of each Row Group and validates column-chunk bounds
/// against `[4..footer_start]`.
pub(crate) fn row_group_column_spans(
    metadata: &parquet::file::metadata::ParquetMetaData,
    footer_start: u64,
) -> Result<Vec<(u64, u64, Vec<(u64, u64, u16)>)>> {
    let mut groups = Vec::with_capacity(metadata.num_row_groups());
    for (rg_idx, rg) in metadata.row_groups().iter().enumerate() {
        if rg.num_columns() == 0 {
            return Err(invalid(format!("Parquet row group {rg_idx} has no columns")));
        }
        if rg.num_columns() > usize::from(u16::MAX) {
            return Err(invalid("Parquet row group exceeds addressable column count"));
        }
        let mut cols = Vec::with_capacity(rg.num_columns());
        for (col_idx, col) in rg.columns().iter().enumerate() {
            if col.file_path().is_some() {
                return Err(invalid("External Parquet column chunk file paths are not supported"));
            }
            let data_offset = u64::try_from(col.data_page_offset())
                .map_err(|_| invalid("Negative Parquet data page offset"))?;
            let start = match col.dictionary_page_offset() {
                Some(dict) => {
                    let dict = u64::try_from(dict)
                        .map_err(|_| invalid("Negative Parquet dictionary page offset"))?;
                    if dict > data_offset {
                        return Err(invalid("Parquet dictionary page follows data page"));
                    }
                    dict
                }
                None => data_offset,
            };
            let compressed = u64::try_from(col.compressed_size())
                .map_err(|_| invalid("Negative Parquet column chunk compressed size"))?;
            let end = start
                .checked_add(compressed)
                .ok_or_else(|| invalid("Parquet column chunk byte range overflows"))?;
            if start < 4 || end > footer_start {
                return Err(invalid("Parquet column chunk falls outside file data bounds"));
            }
            cols.push((start, end, col_idx as u16));
        }
        cols.sort_unstable_by_key(|(start, end, col_idx)| (*start, *end, *col_idx));
        let mut cursor = cols[0].0;
        for &(start, end, _) in &cols {
            if start < cursor {
                return Err(invalid("Parquet column chunks overlap within a row group"));
            }
            cursor = end;
        }
        let rg_start = cols[0].0;
        let rg_end = cursor;
        groups.push((rg_start, rg_end, cols));
    }
    groups.sort_unstable_by_key(|(start, end, _)| (*start, *end));
    let mut prev_end = 4u64;
    for &(start, end, _) in &groups {
        if start < prev_end {
            return Err(invalid("Parquet row groups overlap or precede the PAR1 header"));
        }
        prev_end = end;
    }
    Ok(groups)
}

/// Parses and validates a Parquet file's magic, footer, and Row Group column-chunk boundaries,
/// emitting its `PageLayout`.
fn parquet_pages(reader: &mut dyn ReadSeek, length: u64) -> Result<PageLayout> {
    if length < 12 {
        return Err(invalid("Parquet file shorter than its header and footer magic"));
    }
    if &read_at(reader, 0, 4)?[..] != PARQUET_MAGIC {
        return Err(invalid("Parquet file has no leading PAR1 magic"));
    }
    let tail: [u8; 8] = read_at(reader, length - 8, 8)?
        .try_into()
        .map_err(|_| invalid("Parquet tail"))?;
    if &tail[4..] != PARQUET_MAGIC {
        return Err(invalid("Parquet file has no trailing PAR1 magic"));
    }
    let footer_length = u64::from(u32::from_le_bytes(tail[..4].try_into().map_err(invalid)?));
    let footer_start = length
        .checked_sub(8 + footer_length)
        .ok_or_else(|| invalid("Parquet footer exceeds its file"))?;
    if footer_start < 4 {
        return Err(invalid("Parquet footer overlaps the leading PAR1 header"));
    }
    let footer_bytes = read_at(
        reader,
        footer_start,
        usize::try_from(footer_length).map_err(invalid)?,
    )?;
    let metadata = ParquetMetaDataReader::decode_metadata(&footer_bytes).map_err(invalid)?;

    let groups = row_group_column_spans(&metadata, footer_start)?;

    let mut pages = Vec::with_capacity(groups.len() + 2);
    // Page 0: leading PAR1 magic (4 bytes).
    pages.push(page_of(4));

    let mut at = 4u64;
    for (idx, (rg_start, rg_end, cols)) in groups.iter().enumerate() {
        let mut chunks = Vec::with_capacity(cols.len() + 2);
        // Any gap preceding this row group (only possible before RG 0 if non-contiguous) stays in its page.
        if *rg_start > at {
            push_span(&mut chunks, ChunkOf::Page, *rg_start - at);
        }
        let mut cursor = *rg_start;
        for &(col_start, col_end, col_idx) in cols {
            if col_start > cursor {
                push_span(&mut chunks, ChunkOf::Page, col_start - cursor);
            }
            if col_end > col_start {
                push_span(&mut chunks, ChunkOf::Column(col_idx), col_end - col_start);
            }
            cursor = col_end;
        }
        // Any trailing padding gap between Row Group `idx` and Row Group `idx + 1`
        // (e.g., from zero-padded Row-Group redaction) stays inside Page `idx + 1`
        // so Row Group `g` always maps 1-to-1 to RTDB page `g + 1`.
        let page_end = match groups.get(idx + 1) {
            Some((next_start, _, _)) => *next_start,
            None => *rg_end,
        };
        if page_end > cursor {
            push_span(&mut chunks, ChunkOf::Page, page_end - cursor);
        }
        if chunks.is_empty() {
            chunks.push(Chunk {
                length: 0,
                of: ChunkOf::Page,
            });
        }
        pages.push(chunks);
        at = page_end;
    }

    // Final page: footer bytes (plus any optional index/padding bytes between last Row Group and footer).
    pages.push(page_of(length - at));
    PageLayout::new(pages)
}
