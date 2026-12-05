//! One test cell for Multi serving: a memory head register, a domain store and key service, and databases over them.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_unit_store::crypt::StorageDomain;
use crate::local_key_service::LocalKeyService;
use crate::{keyrings::ManualClock, log_cell::LogCell};
use rtdb_writer::{DomainOptions, DomainStorage, MultiDatabase};
use rtdb_erasure::{ByReachability, Collector};

use rtdb_fold_persisted::PartitionValue;
use rtdb_fold_persisted::artefact_contracts::ArtefactKind;
use rtdb_fold_persisted::table_catalog::Limits;
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::keyrings::L_KEY;
use crate::memory_store::MemoryStore;
use rtdb_unit_store::{ObjectStore};
use {rtdb_budget::memory::MemoryBudget, rtdb_value::{error::Result, timestamp::Timestamp}};
use uuid::Uuid;

use rtdb_log::{LogId, LogLimits, SignedTime, WitnessSource};

/// A witness source that signs the same interval over whatever challenge it is given.
#[derive(Clone, Copy, Debug)]
pub struct FixedWitnesses {
    pub lower: Timestamp,
    pub upper: Timestamp,
}

#[async_trait]
impl WitnessSource for FixedWitnesses {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<SignedTime> {
        Ok(SignedTime { challenge, lower: self.lower, upper: self.upper })
    }
}

/// The cell's limits every head register names, without which funded writes, timed Store appends and key rotations
/// refuse.
const LIMITS: LogLimits = LogLimits { quiet_ms: 100, quota_bytes: 64 << 20, max_record_bytes: 1 << 20, db_log: LogId(1) };

pub struct TestCell {
    pub memory: Arc<MemoryBudget>,
    pub buffers: Arc<BufferPool>,
    logs: LogCell,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualClock>,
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
        Self::building(store, clock, time_witnesses, Vec::new())
    }

    /// [`Self::over`], whose writers' job passes also build `artefact_kinds`.
    pub fn building(
        store: Arc<dyn ObjectStore>, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, time_witnesses: Arc<dyn WitnessSource>,
        artefact_kinds: Vec<Arc<dyn ArtefactKind<PartitionValue>>>,
    ) -> Self {
        let memory = MemoryBudget::new(64 << 20);
        let options = DomainOptions {
            runtime_clock: &crate::TestHostClock,
            drift_micros: 1,
            limits: Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: Arc::clone(&memory),
            buffer_bytes: 1 << 20,
            clock,
            disposal_pace: Duration::from_secs(5 * 60),
            artefact_kinds,
            search_audit: Arc::new(rtdb_search::SearchRunAudit),
            read_cache: None,
            plaintext_cache: None,
            lineage_secrets: Arc::new(crate::keys::TestLineageSecret),
            adapter_erasure: Arc::new(rtdb_erasure::OrderedAdapterErasure),
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            erase_inflight: rtdb_fold_persisted::meta::erase_inflight::EraseInflight::DEFAULT,
        };
        let lease = Arc::new(ManualClock::default());
        let keyrings = futures::executor::block_on(crate::keyrings::memory_keyrings(lease.clone())).expect("a key home in memory opens");
        let storage = DomainStorage::new(
            StorageDomain::new("test").unwrap(), Arc::clone(&store), Arc::new(LocalKeyService::default()), keyrings, options, Arc::new(ByReachability),
        ).unwrap().with_witnesses(time_witnesses).with_masking_marks(rtdb_store::directory::Registers::new(Arc::new(crate::memory_store::MemoryStore::default())));
        let logs = LogCell::new(storage, store).with_limits(Some(LIMITS));
        Self { memory, buffers: logs.storage().buffers(), logs, lease }
    }

    /// The same cell, whose writers opened from here on run under the cell bound `erase_inflight`.
    pub fn with_erase_inflight(&self, erase_inflight: rtdb_fold_persisted::meta::erase_inflight::EraseInflight) -> Self {
        let logs = self.logs.with_storage(self.logs.storage().clone().with_erase_inflight(erase_inflight));
        Self { memory: Arc::clone(&self.memory), buffers: Arc::clone(&self.buffers), logs, lease: Arc::clone(&self.lease) }
    }

    /// Moves the lease clock on by `L_KEY`, past every masking mark and keyring the cell's node holds.
    pub fn past_lease(&self) {
        self.lease.advance(L_KEY);
    }

    /// Moves the lease clock on by `by`.
    pub fn advance_lease(&self, by: Duration) {
        self.lease.advance(by);
    }

    pub fn storage(&self) -> &DomainStorage {
        self.logs.storage()
    }

    /// The collection, disposal and erase passes over the cell's domain.
    pub fn collector(&self) -> Collector {
        Collector::over(self.logs.storage())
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
