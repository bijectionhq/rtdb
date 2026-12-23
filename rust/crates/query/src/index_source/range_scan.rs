use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_query_scan::{MAX_SCAN_BATCH_BYTES, RangeFile, RangePageRead, RangeReadBatch};
use {rtdb_value::error::{Anomaly, Result}, rtdb_store::{self as store}};

use rtdb_fold_persisted::persisted::PageReader;

pub(super) struct PrimaryRangeFile(pub(super) PageReader);

#[async_trait::async_trait]
impl RangeFile for PrimaryRangeFile {
    fn damaged(&self, message: &str) -> Anomaly { self.0.damaged(message) }

    async fn read_grouped(
        &mut self, pages: &[usize], memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>> {
        if pages.len() < 2 { return Ok(None); }
        if self.0.ensure_parquet(memory).await?.is_some() { return Ok(None); }
        self.0.open(memory).await?;
        let opened = self.0.opened().ok_or_else(super::unopened)?;
        let mut ranges = Vec::with_capacity(pages.len());
        let mut bytes = 0;
        for page in pages {
            let range = opened.layout.decoder.page_range(*page)?;
            bytes += range.end - range.start;
            if bytes > MAX_SCAN_BATCH_BYTES { break; }
            ranges.push(range);
        }
        if ranges.len() < 2 { return Ok(None); }
        let remaining = ranges.len();
        match self.0.storage().scan_ranges(self.0.key(), opened.layout.file_size, ranges, memory) {
            Ok(pages) => Ok(Some(RangeReadBatch { remaining, pages })),
            Err(error) => {
                let error = Anomaly::from(error);
                if error.is_memory_exhausted() { Ok(None) } else { Err(error) }
            }
        }
    }

    fn read_ahead(
        &self, pages: &mut dyn Iterator<Item = usize>,
        max_pages: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>> {
        let Some(opened) = self.0.opened() else { return Ok(None); };
        if opened.layout.directory.is_none() { return Ok(None); }
        if !self.0.storage().object_store().keeps_scan_ranges(self.0.key()) { return Ok(None); }
        let Some(first_page) = pages.next() else { return Ok(None); };
        let headroom = memory.limit_bytes().saturating_sub(memory.used_bytes()) / 8;
        let maximum_bytes = MAX_SCAN_BATCH_BYTES.min(headroom as u64);
        let Ok(_reservation) = memory.reserve(max_pages * std::mem::size_of::<std::ops::Range<u64>>()) else { return Ok(None); };
        let layout = &opened.layout;
        let first = layout.decoder.page_range(first_page)?;
        let start = first.start;
        let mut end = first.end;
        let mut ranges = Vec::with_capacity(max_pages);
        ranges.push(first);
        for page in pages.take(max_pages.saturating_sub(1)) {
            let range = layout.decoder.page_range(page)?;
            if range.start != end || range.end - start > maximum_bytes { break; }
            end = range.end;
            ranges.push(range);
        }
        let remaining = ranges.len();
        if remaining < 2 { return Ok(None); }
        match self.0.storage().scan_ranges(self.0.key(), layout.file_size, ranges, memory) {
            Ok(pages) => Ok(Some(RangeReadBatch { remaining, pages })),
            Err(error) => {
                let error = Anomaly::from(error);
                if error.is_memory_exhausted() { Ok(None) } else { Err(error) }
            }
        }
    }

    async fn decode(&mut self, read: RangePageRead<'_>) -> Result<Arc<IndexBatch>> {
        let RangePageRead { page, columns, wire, memory } = read;
        self.0.decode_scan_page(page, memory, wire, || columns).await
    }
}
