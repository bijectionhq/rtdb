//! One test cell for Multi serving: databases placed on in-process keepers, over a storage domain opened at a memory
//! provider leaf with its key service, keyrings and masking marks.

use std::{sync::Arc, time::Duration};

use rtdb_blob::{RetirementHandle, StorageRoot, memory::MemoryBlobStore};
use rtdb_erasure::{ByReachability, Collector};
use rtdb_fold_persisted::{catalog::Limits, derived::DerivedBuilder};
use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock};
use rtdb_log::CellLimits;
use rtdb_store::{memory::MemoryStore, register_space::RegisterSpaceStore};
use rtdb_unit_store::{
    ObjectStore, cache::BufferPool, crypt::StorageDomain, keyrings::L_KEY, retirement::ObjectRetirement,
    unit_store::{PlaintextTier, UnitStore},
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
pub struct PlacedCell {
    pub memory: Arc<MemoryBudget>,
    pub buffers: Arc<BufferPool>,
    logs: CellLogs,
    /// The domain's collection, which deletes through the leaf's retirement.
    collection: Arc<crate::DomainCollection>,
    /// The leaf's object retirement, which the cell's collection and disposal delete through.
    retirement: Arc<RetirementHandle>,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualLeaseClock>,
}

impl PlacedCell {
    /// A cell whose keepers start at `[0, 1]`, its writers stamping transactions with `clock`.
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self::building(clock, Vec::new())
    }

    /// [`Self::new`], whose writers' job passes also build the plug-in `builders`.
    pub fn building(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, builders: Vec<Arc<dyn DerivedBuilder>>) -> Self {
        Self::open(clock, builders, None)
    }

    /// [`Self::new`], whose collection keeps its reclaim registers and fork staging in `registers` rather than in the
    /// leaf's register space.
    pub fn reclaiming_in(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, registers: rtdb_store::directory::Registers) -> Self {
        Self::open(clock, Vec::new(), Some(registers))
    }

    fn open(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, builders: Vec<Arc<dyn DerivedBuilder>>,
        registers: Option<rtdb_store::directory::Registers>,
    ) -> Self {
        struct ClosureWall(Arc<dyn Fn() -> Timestamp + Send + Sync>);
        impl rtdb_effects::WallClock for ClosureWall {
            fn now(&self) -> rtdb_effects::WallTime {
                rtdb_effects::WallTime::from_micros((self.0)().0)
            }
        }
        let memory = MemoryBudget::new(64 << 20);
        let settings = DatabaseSettings {
            monotonic: rtdb_effects::system::monotonic(),
            wall: Arc::new(ClosureWall(clock)),
            limits: Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: Arc::clone(&memory),
            buffer_bytes: 1 << 20,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
        };
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = futures::executor::block_on(rtdb_keys::memory::memory_keyrings(lease.clone())).expect("a key home in memory opens");
        let (opened, retirement) = MemoryBlobStore::new("test")
            .open_with_retirement(&StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let retirement = Arc::new(retirement);
        let (units, spaces) = UnitStore::open_provider(opened, keyrings, PlaintextTier::Off).expect("a unit store opens over the leaf");
        let (keys, key_retirement) = LocalKeyService::default().with_retirement::<rtdb_reclaim::CondemnedSeries>();
        let domain = StorageDomain::new("test").unwrap();
        let incidents = Arc::new(rtdb_observe::reclaim::ReclaimIncidents::default());
        let collection = Arc::new(crate::DomainCollection::new(
            ByReachability::new(key_retirement, ObjectRetirement::Provider(Arc::clone(&retirement))),
            crate::CollectionParts {
                domain: domain.clone(),
                units: units.clone(),
                keys: Arc::clone(&keys),
                options: crate::erasure_options(&settings, Duration::from_secs(5 * 60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES),
                registers: registers.unwrap_or_else(|| rtdb_store::directory::Registers::new(Arc::new(RegisterSpaceStore::new(spaces.registers)))),
                incidents: Arc::clone(&incidents),
                terminals: None,
            },
        ));
        let masking_marks = rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks::new(
            rtdb_store::directory::Registers::new(Arc::new(MemoryStore::default())), domain.as_str().to_owned(),
            Arc::clone(units.keys().clock()),
        );
        let opener = DatabaseOpener::new(OpenerParts {
            domain: domain.clone(),
            units: units.clone(),
            keys,
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::placed_roots::ParentRoots::cached()),
            incidents,
            reclaim: collection.clone(),
            ports: PoolPorts { masking_marks: Some(masking_marks), ..PoolPorts::default() },
        });
        let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
            domain, units, Arc::clone(opener.page_cache()), Arc::clone(&settings.lineage_secrets), collection.clone(),
            rtdb_fold_persisted::derived::DerivedKinds::new(builders).unwrap(), Arc::clone(&memory), settings.erase_ledger_bytes,
        ));
        let store = Arc::clone(opener.store());
        let logs = CellLogs::new(opener, jobs, store).with_limits(LIMITS);
        logs.set_keeper_interval(0, 1);
        Self { memory, buffers: logs.storage().buffers(), logs, collection, retirement, lease }
    }

    /// The same cell, whose writers opened from here on run under the cell bound `erase_inflight`.
    pub fn with_erase_inflight(&self, erase_inflight: rtdb_fold_core::erasure::EraseInflight) -> Self {
        let logs = self.logs.with_storage(self.logs.storage().reconfigured(|settings| settings.erase_inflight = erase_inflight));
        Self {
            memory: Arc::clone(&self.memory), buffers: Arc::clone(&self.buffers), logs, collection: Arc::clone(&self.collection), retirement: Arc::clone(&self.retirement),
            lease: Arc::clone(&self.lease),
        }
    }

    /// Moves the lease clock on by `L_KEY`, past every masking mark and keyring the cell's node holds.
    pub fn past_lease(&self) {
        self.lease.advance(L_KEY);
    }

    /// Moves the lease clock on by `by`.
    pub fn advance_lease(&self, by: Duration) {
        self.lease.advance(by);
    }

    pub fn storage(&self) -> &DatabaseOpener {
        self.logs.storage()
    }

    /// The domain's collection, which the cell's disposal and erase passes run through.
    pub fn collection(&self) -> &Arc<crate::DomainCollection> {
        &self.collection
    }

    /// The storage domain's objects as a node reads and writes them: units sealed under their keyrings, root objects
    /// and registers in their own spaces of the leaf.
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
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
        let storage = self.collection.erasure(self.logs.storage()).with_object_retirement(ObjectRetirement::Provider(Arc::clone(&self.retirement)));
        Collector::over(&storage, self.logs.keeper_time(Uuid::from_u128(1)))
    }

    /// The cell's databases' heads and segments, for their keepers' clocks and for a node that calls them through a
    /// wrapper.
    pub fn logs(&self) -> &CellLogs {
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
