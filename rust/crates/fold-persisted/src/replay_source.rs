//! Read access to a durable prefix, with its own reader lifetime.

use std::sync::Arc;

use rtdb_log::{DurableRoot, Frame, RtdbLog};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;
use zeroize::Zeroizing;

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

/// A record above the root of a recovery image, which keeps it readable after the keys of its region are gone.
pub struct OpenedRecord {
    pub sections: rtdb_history::Entry,
    pub system_time: Option<Timestamp>,
    /// The frame with its plaintext in place of its ciphertext.
    pub image: Zeroizing<Vec<u8>>,
}

/// The reader keeps its seat alive until the scan finishes.
/// A caller can inspect the log without gaining access to the state that applies records.
#[async_trait::async_trait]
pub trait ReplaySource: Send + Sync {
    type Reader: AsRef<dyn RtdbLog> + Send;

    fn storage(&self) -> ReplayStorage<'_>;
    fn check_replay_base(&self, installed: &DurableRoot, image: &ColdImage) -> Result<()>;
    /// Opens the records of `database` up to `through`, a tip that the caller sampled.
    async fn open_reader(&self, database: Uuid, through: Lsn) -> Result<Self::Reader>;
    async fn object_names(&self, database: Uuid) -> Result<rtdb_keys::lineage::ObjectNameKey>;
    /// Refuses a record whose key was erased.
    async fn open_record(&self, at: Lsn, frame: &Frame) -> Result<OpenedRecord>;
}
