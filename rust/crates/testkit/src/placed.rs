//! One test cell for Multi serving: a memory head register, a domain store and key service, and databases over them.

use std::{sync::Arc, time::Duration};

use rtdb_unit_store::crypt::StorageDomain;
use rtdb_keys::memory::LocalKeyService;
use rtdb_keys::memory::ManualLeaseClock;
use crate::log_cell::LogCell;
use rtdb_writer::{DomainOptions, DomainStorage, WriterHandle};
use rtdb_erasure::{ByReachability, Collector};

use rtdb_fold_persisted::PartitionValue;
use rtdb_fold_persisted::derived::ArtefactKind;
use rtdb_fold_persisted::catalog::Limits;
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::keyrings::L_KEY;
use crate::memory_store::MemoryStore;
use rtdb_unit_store::{ObjectStore};
use {rtdb_budget::memory::MemoryBudget, rtdb_value::{error::Result, timestamp::Timestamp}};
use uuid::Uuid;

use rtdb_log::CellLimits;

/// The cell's limits every head register names, without which funded writes, timed Store appends and key rotations
/// refuse.
const LIMITS: CellLimits = CellLimits::from_quiet_ms(100, 64 << 20, 1 << 20);

pub struct TestCell {
    pub memory: Arc<MemoryBudget>,
    pub buffers: Arc<BufferPool>,
    logs: LogCell,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualLeaseClock>,
}

impl TestCell {
    /// A cell over an in-memory store whose keepers start at `[0, 1]`.
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self::over(Arc::new(MemoryStore::default()), clock)
    }

    /// A cell whose domain objects live in `store`.
    pub fn over(store: Arc<dyn ObjectStore>, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self::building(store, clock, Vec::new())
    }

    /// [`Self::over`], whose writers' job passes also build `artefact_kinds`.
    pub fn building(
        store: Arc<dyn ObjectStore>, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
        artefact_kinds: Vec<Arc<dyn ArtefactKind<PartitionValue>>>,
    ) -> Self {
        struct ClosureWall(Arc<dyn Fn() -> Timestamp + Send + Sync>);
        impl rtdb_effects::WallClock for ClosureWall {
            fn now(&self) -> rtdb_effects::WallTime {
                rtdb_effects::WallTime::from_micros((self.0)().0)
            }
        }
        let memory = MemoryBudget::new(64 << 20);
        let options = DomainOptions {
            monotonic: rtdb_effects::system::monotonic(),
            wall: Arc::new(ClosureWall(clock)),
            limits: Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: Arc::clone(&memory),
            buffer_bytes: 1 << 20,
            disposal_pace: Duration::from_secs(5 * 60),
            derived_kinds: rtdb_fold_persisted::derived::DerivedKinds::new(artefact_kinds).unwrap(),
            read_cache: None,
            plaintext_tier: rtdb_unit_store::unit_store::PlaintextTier::Off,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
        };
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = futures::executor::block_on(rtdb_keys::memory::memory_keyrings(lease.clone())).expect("a key home in memory opens");
        let (keys, retirement) = LocalKeyService::default().with_retirement::<rtdb_erasure::CondemnedSeries>();
        let storage = DomainStorage::new(
            StorageDomain::new("test").unwrap(), Arc::clone(&store), keys, keyrings, options,
            Arc::new(rtdb_cell::DomainCollection(ByReachability::new(retirement))),
        ).unwrap().with_masking_marks(rtdb_store::directory::Registers::new(Arc::new(crate::memory_store::MemoryStore::default())));
        let logs = LogCell::new(storage, store).with_limits(LIMITS);
        logs.set_keeper_interval(0, 1);
        Self { memory, buffers: logs.storage().buffers(), logs, lease }
    }

    /// The same cell, whose writers opened from here on run under the cell bound `erase_inflight`.
    pub fn with_erase_inflight(&self, erase_inflight: rtdb_fold_core::erasure::EraseInflight) -> Self {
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

    /// Sets the keepers' clocks so their verified witnessed interval is `[lower, upper]`.
    pub fn set_keeper_interval(&self, lower: i64, upper: i64) {
        self.logs.set_keeper_interval(lower, upper);
    }

    pub fn keeper_time(&self, db_id: Uuid) -> rtdb_log::KeeperTime {
        self.logs.keeper_time(db_id)
    }

    /// The collection, disposal and erase passes over the cell's domain.
    pub fn collector(&self) -> Collector {
        Collector::over(&rtdb_cell::erasure_storage(self.logs.storage()), self.logs.keeper_time(Uuid::from_u128(1)))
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
    pub async fn writer(&self, db_id: Uuid, node: u8) -> WriterHandle {
        self.try_writer(db_id, node).await.unwrap()
    }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: rtdb_writer::SeatGrant) -> WriterHandle {
        self.logs.writer_with_grant(db_id, node, grant).await.unwrap()
    }

    /// [`Self::writer`], refusing when the seal or the open does.
    pub async fn try_writer(&self, db_id: Uuid, node: u8) -> Result<WriterHandle> {
        self.logs.writer(db_id, node).await
    }

    /// A reader of `db_id` that never seals.
    pub async fn reader(&self, db_id: Uuid) -> WriterHandle {
        self.logs.reader(db_id).await.unwrap()
    }
}
