use std::sync::Arc;

use futures::stream::BoxStream;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::metadata::{MetadataFile, OpenedPointDirectory};
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_unit_store::cache::CacheLease;
use rtdb_value::error::{Anomaly, Result};

pub const MAX_SCAN_BATCH_BYTES: u64 = 4 << 20;

pub struct RangeMetadata {
    pub file: Arc<MetadataFile>,
    point: Option<OpenedPointDirectory>,
    _reservation: Arc<MemoryReservation>,
}

impl RangeMetadata {
    pub fn new(file: Arc<MetadataFile>, point: Option<OpenedPointDirectory>, reservation: Arc<MemoryReservation>) -> Self {
        Self { file, point, _reservation: reservation }
    }

    /// Returns the sealed `PageDirectory` carried by the run index, if present.
    pub fn page_directory(&self) -> Option<&rtdb_format::page_directory::PageDirectory> {
        self.point.as_ref().map(|opened| opened.directory.pages.as_ref())
    }
}

pub struct OpenedRange {
    pub metadata: RangeMetadata,
    pub file: Box<dyn RangeFile>,
}

pub struct RangePageRead<'a> {
    pub page: usize,
    pub columns: &'a [String],
    pub wire: Option<CacheLease>,
    pub memory: &'a Arc<MemoryBudget>,
}

pub struct RangeReadBatch {
    pub remaining: usize,
    pub pages: BoxStream<'static, rtdb_unit_contract::error::Result<CacheLease>>,
}

#[async_trait::async_trait]
pub trait RangeFile: Send + Sync {
    /// The error of this file for what `message` says of its stored bytes.
    fn damaged(&self, message: &str) -> Anomaly;

    async fn read_grouped(
        &mut self, pages: &[usize], columns: &[String], memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>>;

    fn read_ahead(
        &self, pages: &mut dyn Iterator<Item = usize>,
        max_pages: usize, columns: &[String], memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>>;

    async fn decode(&mut self, read: RangePageRead<'_>) -> Result<Arc<IndexBatch>>;
}
