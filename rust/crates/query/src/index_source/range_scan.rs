use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_query_scan::{MAX_SCAN_BATCH_BYTES, RangeFile, RangePageRead, RangeReadBatch};
use rtdb_value::error::{Anomaly, Result};

use rtdb_fold_persisted::persisted::{PageReader, ScanProjection};

#[path = "range_scan_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod range_scan_step;

pub(super) struct PrimaryRangeFile(pub(super) PageReader);

impl PrimaryRangeFile {
    fn scan_group(
        &self, file_size: u64, ranges: Vec<std::ops::Range<u64>>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>> {
        let remaining = ranges.len();
        if !range_scan_step::can_group(remaining) { return Ok(None); }
        match self.0.storage().scan_ranges(self.0.key(), file_size, ranges, memory) {
            Ok(pages) => Ok(Some(RangeReadBatch { remaining, pages })),
            Err(error) => {
                let error = Anomaly::from(error);
                let exhausted = error.is_memory_exhausted();
                range_scan_step::scan_failure(error, exhausted)?;
                Ok(None)
            }
        }
    }
}

#[async_trait::async_trait]
impl RangeFile for PrimaryRangeFile {
    fn damaged(&self, message: &str) -> Anomaly { self.0.damaged(message) }

    async fn read_grouped(
        &mut self, pages: &[usize], projection: &ScanProjection, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>> {
        if !range_scan_step::can_group(pages.len()) { return Ok(None); }
        if self.0.ensure_parquet(memory).await?.is_some() { return Ok(None); }
        self.0.open(memory).await?;
        let opened = self.0.opened().ok_or_else(super::unopened)?;
        let cached = self.0.scan_cache_hint(projection);
        let mut ranges = Vec::with_capacity(pages.len());
        let mut bytes = 0;
        for page in pages {
            if cached(*page) { break; }
            let range = opened.layout.decoder.page_range(*page)?;
            let Some(total) = range_scan_step::extend_group(bytes, range.start, range.end, MAX_SCAN_BATCH_BYTES) else { break; };
            bytes = total;
            ranges.push(range);
        }
        self.scan_group(opened.layout.file_size, ranges, memory)
    }

    fn read_ahead(
        &self, pages: &mut dyn Iterator<Item = usize>,
        max_pages: usize, projection: &ScanProjection, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>> {
        let Some(opened) = self.0.opened() else { return Ok(None); };
        if opened.layout.directory.is_none() { return Ok(None); }
        if !self.0.storage().object_store().keeps_scan_ranges(self.0.key()) { return Ok(None); }
        let cached = self.0.scan_cache_hint(projection);
        let mut pages = pages.take_while(|page| !cached(*page));
        let Some(first_page) = pages.next() else { return Ok(None); };
        let headroom = range_scan_step::free_bytes(memory.limit_bytes(), memory.used_bytes());
        let maximum_bytes = range_scan_step::ahead_budget(headroom, MAX_SCAN_BATCH_BYTES);
        let Ok(_reservation) = memory.reserve(max_pages * std::mem::size_of::<std::ops::Range<u64>>()) else { return Ok(None); };
        let layout = &opened.layout;
        let ranges = ahead_ranges(first_page, &mut pages, max_pages, maximum_bytes, |page| layout.decoder.page_range(page))?;
        self.scan_group(layout.file_size, ranges, memory)
    }

    async fn decode(&mut self, read: RangePageRead<'_>) -> Result<Arc<IndexBatch>> {
        let RangePageRead { page, projection, wire, memory } = read;
        self.0.decode_scan_page(page, memory, wire, projection).await
    }
}

fn ahead_ranges(
    first_page: usize, pages: &mut dyn Iterator<Item = usize>, max_pages: usize, maximum_bytes: u64,
    page_range: impl Fn(usize) -> Result<std::ops::Range<u64>>,
) -> Result<Vec<std::ops::Range<u64>>> {
    let first = page_range(first_page)?;
    let start = first.start;
    let mut end = first.end;
    let mut ranges = Vec::with_capacity(max_pages);
    ranges.push(first);
    for page in pages.take(range_scan_step::after_first(max_pages)) {
        let range = page_range(page)?;
        if !range_scan_step::extends_run(start, end, range.start, range.end, maximum_bytes) { break; }
        end = range.end;
        ranges.push(range);
    }
    Ok(ranges)
}
