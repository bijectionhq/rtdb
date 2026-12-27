//! Blocks of a stored file that are encoded to stand in for others, and a file made of them.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use rtdb_budget::memory::MemoryBudget;
use rtdb_ipc::{canonical, invalid};
use rtdb_value::page_layout::Paging;
use rtdb_value::error::Result;

/// `page` encoded as one record-batch block of exactly the given metadata and body lengths, padded with zeros, so that
/// it stands in for a block of those lengths in a file whose footer stays as written; refused where it outgrows either.
pub fn encode_padded_page(
    schema: &Schema, page: &RecordBatch, metadata_length: i32, body_length: i64, memory: &Arc<MemoryBudget>,
) -> Result<Vec<u8>> {
    canonical::encode_padded_record_batch(schema, page, metadata_length, body_length, memory)
}

/// An Arrow file of `schema` whose record-batch blocks are `blocks`, each an encoded block with its metadata and body
/// lengths, in order, with the page of the file's [`super::pages::ARROW_FILE`] layout each block is.
pub fn write_prepared_file(schema: &Schema, blocks: &[(Vec<u8>, i32, i64)]) -> Result<(Vec<u8>, Vec<u32>)> {
    let mut writer = canonical::FileWriter::new(Vec::new(), schema)?;
    let mut offsets = Vec::with_capacity(blocks.len());
    for (block, metadata_length, body_length) in blocks {
        offsets.push(writer.position());
        writer.write_prepared(schema, block, *metadata_length, *body_length)?;
    }
    let bytes = writer.finish()?;
    let layout = super::pages::ARROW_FILE.layout_bytes(&bytes)?;
    let mut starts = Vec::with_capacity(layout.page_count());
    let mut at = 0u64;
    for page in layout.pages() {
        starts.push(at);
        at += page.iter().map(|chunk| u64::from(chunk.length)).sum::<u64>();
    }
    let pages = offsets.iter().map(|offset| starts.iter().position(|start| start == offset)
        .and_then(|page| u32::try_from(page).ok())
        .ok_or_else(|| invalid("A prepared block starts no page of its file"))).collect::<Result<Vec<_>>>()?;
    Ok((bytes, pages))
}
