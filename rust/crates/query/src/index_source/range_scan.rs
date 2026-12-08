use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_query_scan::{MAX_SCAN_BATCH_BYTES, RangeFile, RangePageRead, RangeReadBatch};
use rtdb_store::FrameRange;
use {rtdb_value::error::Result, rtdb_blob::{key::ObjectKey}, rtdb_store::{self as store}};

use rtdb_fold_persisted::persisted::PageReader;

pub(super) struct PrimaryRangeFile(pub(super) PageReader);

#[async_trait::async_trait]
impl RangeFile for PrimaryRangeFile {
    fn key(&self) -> &ObjectKey { self.0.key() }

    async fn read_grouped(
        &mut self, pages: &[usize], memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>> {
        if pages.len() < 2 { return Ok(None); }
        self.0.open(memory).await?;
        let opened = self.0.opened().expect("the data file is open");
        let directory = opened.layout.directory.as_ref();
        let mut ranges = Vec::with_capacity(pages.len());
        let mut frames = Vec::with_capacity(pages.len());
        let mut bytes = 0;
        for page in pages {
            let range = opened.layout.decoder.page_range(*page)?;
            bytes += range.end - range.start;
            if bytes > MAX_SCAN_BATCH_BYTES { break; }
            if let Some(directory) = directory {
                frames.push(FrameRange { range: range.clone(), digest: directory.digest(*page)? });
            }
            ranges.push(range);
        }
        if ranges.len() < 2 { return Ok(None); }
        let remaining = ranges.len();
        let length = opened.layout.file_size;
        let pages = if !frames.is_empty() {
            self.0.storage().scan_frames(self.0.key(), length, self.0.version(), frames, memory)
        } else {
            self.0.storage().scan_ranges(self.0.key(), length, self.0.version(), ranges, memory)
        };
        match pages {
            Ok(pages) => Ok(Some(RangeReadBatch { remaining, pages })),
            Err(rtdb_blob::error::Error::MemoryLimit { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn read_ahead(
        &self, pages: &mut dyn Iterator<Item = usize>,
        max_pages: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>> {
        let Some(opened) = self.0.opened() else { return Ok(None); };
        let Some(directory) = &opened.layout.directory else { return Ok(None); };
        if !self.0.storage().object_store().keeps_scan_ranges(self.0.key()) { return Ok(None); }
        let Some(first_page) = pages.next() else { return Ok(None); };
        let headroom = memory.limit_bytes().saturating_sub(memory.used_bytes()) / 8;
        let maximum_bytes = MAX_SCAN_BATCH_BYTES.min(headroom as u64);
        let Ok(_reservation) = memory.reserve(max_pages * std::mem::size_of::<FrameRange>()) else { return Ok(None); };
        let layout = &opened.layout;
        let first = layout.decoder.page_range(first_page)?;
        let start = first.start;
        let mut end = first.end;
        let mut frames = Vec::with_capacity(max_pages);
        frames.push(FrameRange { range: first, digest: directory.digest(first_page)? });
        for page in pages.take(max_pages.saturating_sub(1)) {
            let range = layout.decoder.page_range(page)?;
            if range.start != end || range.end - start > maximum_bytes { break; }
            end = range.end;
            frames.push(FrameRange { range, digest: directory.digest(page)? });
        }
        let remaining = frames.len();
        if remaining < 2 { return Ok(None); }
        match self.0.storage().scan_frames(self.0.key(), layout.file_size, self.0.version(), frames, memory) {
            Ok(pages) => Ok(Some(RangeReadBatch { remaining, pages })),
            Err(rtdb_blob::error::Error::MemoryLimit { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn decode(&mut self, read: RangePageRead<'_>) -> Result<Arc<IndexBatch>> {
        let RangePageRead { page, columns, wire, memory } = read;
        self.0.decode_scan_page(page, memory, wire, || columns).await
    }
}
