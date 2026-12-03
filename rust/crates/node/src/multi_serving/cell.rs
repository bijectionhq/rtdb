//! One test cell for Multi serving: a memory head register, a domain store and key service, and residences over them.

use std::{sync::Arc, time::Duration};

use rtdb_crypt::{LocalKeyService, StorageDomain};
use rtdb_db::{DomainOptions, DomainStorage, LogCell, MultiDatabase};
use rtdb_index::catalog::Limits;
use rtdb_storage::{cache::BufferPool, sealing::keyrings::UnitKeyrings};
use rtdb_store::{MemoryStore, ObjectStore};
use rtdb_stream_log::{LogId, log::LogLimits};
use rtdb_types::{MemoryBudget, Result, Timestamp};
use uuid::Uuid;

use crate::{FixedWitnesses, WitnessSource};

/// The cell's limits every head register names, without which funded writes, timed Store appends and key rotations
/// refuse.
const LIMITS: LogLimits = LogLimits { quiet_ms: 100, quota_bytes: 64 << 20, max_record_bytes: 1 << 20, db_log: LogId(1) };

pub struct TestCell {
    pub memory: Arc<MemoryBudget>,
    pub buffers: Arc<BufferPool>,
    logs: LogCell,
}

impl TestCell {
    /// A cell whose keepers sign the interval `[0, 1]` over every challenge.
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        let time_witnesses = Arc::new(FixedWitnesses { lower: Timestamp(0), upper: Timestamp(1) });
        Self::over(Arc::new(MemoryStore::default()), clock, time_witnesses)
    }

    /// A cell whose domain objects live in `store` and whose signed time comes from `witnesses`.
    pub fn over(
        store: Arc<dyn ObjectStore>, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, time_witnesses: Arc<dyn WitnessSource>,
    ) -> Self {
        let memory = MemoryBudget::new(64 << 20);
        let options = DomainOptions {
            drift_micros: 1,
            limits: Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: Arc::clone(&memory),
            buffer_bytes: 1 << 20,
            clock,
            disposal_pace: Duration::from_secs(5 * 60),
            artefact_kinds: Vec::new(),
            read_cache: None,
            plaintext_cache: None,
            lineage_secrets: Arc::new(rtdb_types::TestLineageSecret),
            db_log_keys: rtdb_db::KeyHomeLogKeys::in_memory(),
            erase_backlog: rtdb_db::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_db::DEFAULT_ERASE_LEDGER_BYTES,
            erase_audit_pages: rtdb_db::DEFAULT_ERASE_AUDIT_PAGES,
            adapter_receipt_retention: rtdb_db::DEFAULT_ADAPTER_RECEIPT_RETENTION,
        };
        let storage = DomainStorage::new(
            StorageDomain::new("test").unwrap(), Arc::clone(&store), Arc::new(LocalKeyService::default()), UnitKeyrings::in_memory(), options,
        ).unwrap().with_witnesses(time_witnesses);
        let logs = LogCell::new(storage, store);
        logs.log().set_limits(Some(LIMITS));
        Self { memory, buffers: logs.storage().buffers(), logs }
    }

    pub fn storage(&self) -> &DomainStorage {
        self.logs.storage()
    }

    /// The cell's head register, for its fault hooks and for a node that calls it through a wrapper.
    pub fn logs(&self) -> &LogCell {
        &self.logs
    }

    /// Creates `db_id` born `Cold` on the empty root.
    pub async fn create(&self, db_id: Uuid) {
        self.logs.create(db_id).await.unwrap();
    }

    /// Node `node`'s writer of `db_id`: it wakes `db_id`, or fails it over from the writer that holds it.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> MultiDatabase {
        self.try_writer(db_id, node).await.unwrap()
    }

    /// [`Self::writer`], refusing when the seal or the open does.
    pub async fn try_writer(&self, db_id: Uuid, node: u8) -> Result<MultiDatabase> {
        self.logs.writer(db_id, node).await
    }

    /// A reader of `db_id` that never seals.
    pub async fn reader(&self, db_id: Uuid) -> MultiDatabase {
        self.logs.reader(db_id).await.unwrap()
    }
}
