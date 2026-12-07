use std::sync::Arc;

use futures::stream::BoxStream;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::metadata::{MetadataFile, OpenedPointDirectory};
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_plan::Schema;
use rtdb_unit_store::cache::CacheLease;
use {rtdb_value::error::Result, rtdb_store as store};

pub const MAX_SCAN_BATCH_BYTES: u64 = 4 << 20;

pub struct RangeMetadata {
    pub file: Arc<MetadataFile>,
    _point: Option<OpenedPointDirectory>,
    _reservation: Arc<MemoryReservation>,
}

impl RangeMetadata {
    pub fn new(file: Arc<MetadataFile>, point: Option<OpenedPointDirectory>, reservation: Arc<MemoryReservation>) -> Self {
        Self { file, _point: point, _reservation: reservation }
    }
}

pub struct OpenedRange {
    pub metadata: RangeMetadata,
    pub file: Box<dyn RangeFile>,
}

pub struct RangePageRead<'a> {
    pub page: usize,
    pub columns: Vec<String>,
    pub filter: Option<&'a Schema>,
    pub wire: Option<CacheLease>,
    pub memory: &'a Arc<MemoryBudget>,
}

pub struct DecodedRangePage {
    pub rows: Arc<IndexBatch>,
    pub reservation: Option<Arc<MemoryReservation>>,
    pub deferred: bool,
}

pub struct RangeReadBatch {
    pub remaining: usize,
    pub pages: BoxStream<'static, rtdb_blob::error::Result<CacheLease>>,
}

#[async_trait::async_trait]
pub trait RangeFile: Send + Sync {
    fn key(&self) -> &rtdb_blob::key::ObjectKey;
    fn view_key(&self) -> &rtdb_blob::key::ObjectKey;
    fn record_cached_read(&self);
    fn can_read_projected(&self, page: usize) -> bool;
    fn can_group_reads(&self) -> bool;

    async fn read_grouped(
        &mut self, pages: &[usize], columns: &[String], memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>>;

    fn read_ahead(
        &self, first: usize, pages: &mut dyn Iterator<Item = usize>, columns: &[String],
        max_pages: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>>;

    async fn decode(&mut self, read: RangePageRead<'_>) -> Result<DecodedRangePage>;
}
