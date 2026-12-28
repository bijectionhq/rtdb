//! Read access to a durable prefix, with its own reader lifetime.

use std::sync::Arc;

use rtdb_log::{DatabaseLog, physical::{Head, Versioned}, segment_log::SegmentLog};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::Result;
use uuid::Uuid;

use crate::{HeadExtension, catalog::PageCache, durable_roots::ColdImage};

/// The catalog and ledgers of the same domain as the opened log.
pub struct ReplayStorage<'a> {
    pub store: &'a Arc<rtdb_unit_store::unit_store::UnitStore>,
    pub domain: &'a str,
    pub page_cache: &'a Arc<PageCache>,
    pub head_codec: &'static dyn HeadExtension,
    pub memory: &'a Arc<rtdb_budget::memory::MemoryBudget>,
    pub masking_marks: Option<&'a rtdb_erase_ledger::erase_ledger::MaskingMarks>,
    pub erase_ledger_bytes: u64,
}

/// The reader keeps its seat alive until the scan finishes.
/// A caller can inspect the log without gaining access to the state that applies records.
#[async_trait::async_trait]
pub trait ReplaySource: Send + Sync {
    type Reader: AsRef<SegmentLog> + Send;

    fn storage(&self) -> ReplayStorage<'_>;
    fn check_replay_base(&self, log: &DatabaseLog, image: &ColdImage) -> Result<()>;
    async fn open_reader(&self, log: DatabaseLog, head: Versioned<Head>) -> Result<Self::Reader>;
    async fn object_names(&self, database: Uuid) -> Result<rtdb_keys::lineage::ObjectNameKey>;
    fn decode_entry_sections(&self, log: &SegmentLog, at: Lsn, bytes: &[u8]) -> Result<rtdb_history::Entry>;
}
