//! One test cell for Multi serving: databases placed on in-process keepers, over a storage domain opened at a memory
//! provider leaf with its key service, keyrings and masking marks.

use std::{sync::Arc, time::Duration};

use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
use rtdb_erasure::{ByReachability, Collector};
use rtdb_catalog::Limits;
use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock};
use rtdb_log::CellLimits;
use {
    rtdb_domain::storage_domain::StorageDomain,
    rtdb_keys::keyrings::L_KEY, rtdb_unit_store::{cache::BufferPool, retirement::ObjectRetirement, unit_store::{PlaintextTier, UnitStore}},
};
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, WriterHandle};
use uuid::Uuid;
use {rtdb_budget::memory::MemoryBudget};

use super::cell_logs::CellLogs;

/// The cell's limits every head register names, without which funded writes, timed Store appends and key rotations
/// refuse.
const LIMITS: CellLimits = CellLimits::from_quiet_ms(100, 64 << 20, 1 << 20);

/// Passive: one cell's databases, logged on in-process keepers ([`CellLogs`]) and stored in one storage domain opened
/// at a [`MemoryBlobStore`] leaf through [`UnitStore::open_provider`], with the lease clock its keyrings and masking
/// marks are leased on.
pub struct HostedCell {
    pub memory: Arc<MemoryBudget>,
    pub buffers: Arc<BufferPool>,
    logs: CellLogs,
    /// The domain's collection, which deletes through the leaf's retirement.
    collection: Arc<rtdb_erasure::DomainCollection>,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualLeaseClock>,
    /// Where the domain keeps its masking marks.
    marks: rtdb_store::register::RegisterStore,
}

/// Marks an erase of `db` at `at` that its ledger in `domain` does not hold, as if the entry had been lost.
pub async fn lose_erase_entry(registers: &rtdb_store::register::RegisterStore, domain: &str, db: Uuid, at: u64) {
    let marks = rtdb_erase_ledger::masking_mark::MaskingMarkRegisters::new(&registers);
    marks.open_masking_mark(domain, rtdb_store::register::Db(db)).await.unwrap();
    marks.advance_masking_mark(domain, rtdb_store::register::Db(db), at, None, 1).await.unwrap();
}

impl HostedCell {
    /// A cell whose keepers start at `[0, 1]`, its writers stamping transactions with `clock`.
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self::open(clock, None, None)
    }

    /// A cell on simulated keepers, every part of which counts the time of `effects`.
    pub fn simulated(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, effects: &rtdb_effects::Effects) -> Self {
        Self::open(clock, None, Some(effects))
    }

    /// A cell whose collection keeps its reclaim registers and fork staging in `registers`.
    pub fn with_scoped_heads(mut self) -> Self {
        self.logs = self.logs.with_scoped_heads();
        self
    }

    pub fn reclaiming_in(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, registers: rtdb_store::register::RegisterStore) -> Self {
        Self::open(clock, Some(registers), None)
    }

    fn open(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, registers: Option<rtdb_store::register::RegisterStore>,
        simulated: Option<&rtdb_effects::Effects>,
    ) -> Self {
        let effects = simulated.cloned().unwrap_or_else(rtdb_effects::system::effects);
        struct ClosureWall(Arc<dyn Fn() -> Timestamp + Send + Sync>);
        impl bijection_effects::WallClock for ClosureWall {
            fn now(&self) -> bijection_effects::WallTime {
                bijection_effects::WallTime::from_micros((self.0)().0)
            }
        }
        let memory = MemoryBudget::new(64 << 20);
        let settings = DatabaseSettings {
            staging_stock_bytes: 64 << 20,
            monotonic: Arc::clone(effects.monotonic()),
            wall: Arc::new(ClosureWall(clock)),
            limits: Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: Arc::clone(&memory),
            buffer_bytes: 1 << 20,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::lineage::fork_fence::FENCE_LEASE,
        };
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings_on(lease.clone(), rtdb_keys::keyrings::key_runtime(&effects)).expect("a key home in memory opens");
        let (opened, retirement) = MemoryBlobStore::new("test")
            .open_with_retirement(effects.monotonic().clone(), effects.entropy().clone(), &StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keyrings, PlaintextTier::Off).expect("a unit store opens over the leaf");
        let (keys, key_retirement) = LocalKeyService::new(Arc::clone(effects.entropy())).with_retirement();
        let domain = StorageDomain::new("test").unwrap();
        let incidents: Arc<dyn rtdb_observe::IncidentSink> = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let collection = Arc::new(rtdb_erasure::DomainCollection::new(
            ByReachability::new(key_retirement),
            rtdb_erasure::CollectionParts {
                domain: domain.clone(),
                units: units.clone(),
                keys: keys.clone(),
                options: rtdb_erasure::ErasureOptions::new(settings.pass_resources(), Duration::from_secs(5 * 60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES),
                registers: registers.unwrap_or_else(|| rtdb_store::register::RegisterStore::new(spaces.registers)),
                incidents: Arc::clone(&incidents),
                terminals: None,
                objects: ObjectRetirement::new(Arc::new(retirement)),
            },
        ).unwrap());
        let marks = rtdb_store::register::RegisterStore::in_memory();
        let masking_marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            marks.clone(), domain.as_str().to_owned(),
            Arc::clone(units.keys().clock()),
        );
        let opener = DatabaseOpener::new(OpenerParts {
            replication: logkeeper_contract::Replication::Standard,
            interpreters: rtdb_writer::OpenerInterpreters::aligned(),
            domain: domain.clone(),
            units: units.clone(),
            keys,
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached()),
            incidents,
            reclaim: collection.clone(),
            ports: PoolPorts { masking_marks: Some(masking_marks), ..PoolPorts::isolated() },
        }).expect("fresh root cache");
        let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
            rtdb_maintenance::MergeConfig::new(std::env::temp_dir()),
            domain, units, Arc::clone(opener.page_cache()), Arc::clone(&settings.lineage_secrets), collection.clone(),
            rtdb_fold_persisted::derived_kinds::DerivedKinds::default(), Arc::clone(&memory),
            Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), opener.masking_marks().cloned(),
        ));
        let store = Arc::clone(opener.store());
        let logs = match simulated {
            Some(effects) => CellLogs::simulated(opener, jobs, store, effects),
            None => CellLogs::new(opener, jobs, store),
        }.with_limits(LIMITS);
        logs.set_keeper_interval(0, 1);
        Self { memory, buffers: logs.storage().buffers(), logs, collection, lease, marks }
    }

    /// The same cell, whose writers opened from here on run under the cell bound `erase_inflight`.
    pub fn with_erase_inflight(&self, erase_inflight: rtdb_fold_core::erasure::EraseInflight) -> Self {
        let logs = self.logs.with_storage(self.logs.storage().clone().with_erase_inflight(erase_inflight));
        Self {
            memory: Arc::clone(&self.memory), buffers: Arc::clone(&self.buffers), logs, collection: Arc::clone(&self.collection),
            lease: Arc::clone(&self.lease), marks: self.marks.clone(),
        }
    }

    /// Lets time pass every write sent so far, so that an erase sent next has its stamp.
    pub fn pass_writes(&self) { self.logs.pass_writes(); }

    /// Moves the lease clock on by `L_KEY`, past every masking mark and keyring the cell's node holds.
    pub fn past_lease(&self) {
        self.lease.advance(L_KEY);
    }

    /// Makes the erase ledger of `db_id` lack an entry that its mark counts ([`lose_erase_entry`]).
    pub async fn lose_erase_entry(&self, db_id: Uuid, at: u64) {
        lose_erase_entry(&self.marks, self.storage().domain_name(), db_id, at).await;
    }

    /// Moves the lease clock on by `by`.
    pub fn advance_lease(&self, by: Duration) {
        self.lease.advance(by);
    }

    pub fn storage(&self) -> &DatabaseOpener {
        self.logs.storage()
    }

    /// The domain's collection, which the cell's disposal and erase passes run through.
    pub fn collection(&self) -> &Arc<rtdb_erasure::DomainCollection> {
        &self.collection
    }

    /// The storage domain's objects as a node reads and writes them: units sealed under their keyrings, root objects
    /// and registers in their own spaces of the leaf.
    pub fn store(&self) -> &Arc<UnitStore> {
        self.logs.storage().store()
    }

    /// Sets the keepers' clocks so their witnessed interval is `[lower, upper]`, neither bound before the one last set.
    pub fn set_keeper_interval(&self, lower: i64, upper: i64) {
        self.logs.set_keeper_interval(lower, upper);
    }

    pub fn keeper_time(&self, db_id: Uuid) -> rtdb_log::KeeperTime {
        self.logs.keeper_time(db_id)
    }

    /// The collection, disposal and erase passes over the cell's domain, deleting through the leaf's retirement.
    pub fn collector(&self) -> Collector {
        let storage = self.collection.erasure_for(&self.logs.storage().domain_floor());
        Collector::over(&storage, self.logs.keeper_time(Uuid::from_u128(1)))
    }

    /// The cell's databases' heads and segments, for their keepers' clocks and for a node that calls them through a
    /// wrapper.
    pub fn logs(&self) -> &CellLogs {
        &self.logs
    }

    /// Creates `db_id` born `Sealed` on the empty root.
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
