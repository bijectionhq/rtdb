use std::sync::Arc;

use futures::stream::BoxStream;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::metadata::{MetadataFile, OpenedPointDirectory};
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_fold_persisted::persisted::{PageRoute, ScanProjection};
use rtdb_unit_store::cache::CacheLease;
use rtdb_value::error::{Anomaly, Result};

pub const MAX_SCAN_BATCH_BYTES: u64 = 4 << 20;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RangeDemand { Topology, Statistics }

pub enum RangeMetadata {
    Directory(OpenedPointDirectory),
    Statistics {
        file: Arc<MetadataFile>,
        point: Option<OpenedPointDirectory>,
        _reservation: Arc<MemoryReservation>,
    },
}

impl RangeMetadata {
    pub fn new(file: Arc<MetadataFile>, point: Option<OpenedPointDirectory>, reservation: Arc<MemoryReservation>) -> Self {
        Self::Statistics { file, point, _reservation: reservation }
    }

    pub(crate) fn root_index(&self) -> Option<usize> {
        match self {
            Self::Directory(point) => point.directory.root_index(),
            Self::Statistics { file, .. } => Some(file.root_index()),
        }
    }

    pub(crate) fn node(&self, index: usize) -> Option<PageRoute<'_>> {
        match self {
            Self::Directory(point) => point.directory.nodes().get(index).map(PageRoute::from),
            Self::Statistics { file, .. } => file.nodes().get(index).map(PageRoute::from),
        }
    }

    /// Returns the sealed `PageDirectory` carried by the run index, if present.
    pub fn page_directory(&self) -> Option<&rtdb_format::page_directory::PageDirectory> {
        match self {
            Self::Directory(point) | Self::Statistics { point: Some(point), .. } => Some(&point.directory.pages),
            Self::Statistics { point: None, .. } => None,
        }
    }
}

pub struct OpenedRange {
    pub metadata: RangeMetadata,
    pub file: Box<dyn RangeFile>,
}

pub struct RangePageRead<'a> {
    pub page: usize,
    pub projection: &'a ScanProjection,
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
        &mut self, pages: &[usize], projection: &ScanProjection, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>>;

    fn read_ahead(
        &self, pages: &mut dyn Iterator<Item = usize>,
        max_pages: usize, projection: &ScanProjection, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<RangeReadBatch>>;

    async fn decode(&mut self, read: RangePageRead<'_>) -> Result<Arc<IndexBatch>>;
}
