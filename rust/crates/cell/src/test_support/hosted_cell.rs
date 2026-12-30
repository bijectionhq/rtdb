//! One test cell for Multi serving: databases placed on in-process keepers, over a storage domain opened at a memory
//! provider leaf with its key service, keyrings and masking marks.

use std::{sync::Arc, time::Duration};

use rtdb_unit_contract::StorageRoot;
use rtdb_blob::memory::MemoryBlobStore;
use rtdb_erasure::{ByReachability, Collector};
use rtdb_catalog::Limits;
use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock};
use {
    rtdb_domain::storage_domain::StorageDomain,
    rtdb_keys::keyrings::L_KEY, rtdb_unit_store::{cache::BufferPool, retirement::ObjectRetirement, unit_store::{PlaintextTier, UnitStore}},
};
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_writer::{ColdParked, DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, SeatGrant, WriterHandle};
use uuid::Uuid;
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_registers::records::ControlRecords;
use rtdb_store::register::RegisterStore;

use super::{cell_logs::CellLogs, keepers::CellKeepers};
use crate::maintenance::{due_runner::CellDueReporter, due_store::DueStore};
use rtdb_maintenance::derived_kinds::DerivedKinds;
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_maintenance::{MergeConfig, jobs::DomainJobs};
use crate::standings::CellStandings;

/// Passive: one cell's databases, logged on in-process keepers ([`CellLogs`]) and stored in one storage domain opened
/// at a [`MemoryBlobStore`] leaf through [`UnitStore::open_provider`], with the lease clock its keyrings and masking
/// marks are leased on.
#[derive(Clone)]
pub struct HostedCell {
    leaf: Arc<MemoryBlobStore>,
    incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
    pub memory: Arc<MemoryBudget>,
    pub buffers: Arc<BufferPool>,
    logs: CellLogs,
    /// The domain's collection, which deletes through the leaf's retirement.
    collection: Arc<rtdb_erasure::DomainCollection>,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualLeaseClock>,
    /// Where the domain keeps its masking marks.
    marks: RegisterStore,
}

/// The clocks, key home and maintenance policy of a cell opened over an in-memory provider.
pub struct HostedCellSetup {
    pub settings: DatabaseSettings,
    pub keepers: CellKeepers,
    pub lease: Arc<ManualLeaseClock>,
    pub keyrings: Arc<UnitKeyrings>,
    pub merge_config: MergeConfig,
    pub derived: DerivedKinds,
}

/// Marks an erase of `db` at `at` that its ledger in `domain` does not hold, as if the entry had been lost.
pub async fn lose_erase_entry(registers: &RegisterStore, domain: &str, db: Uuid, at: u64) {
    let marks = rtdb_erase_ledger::masking_mark::MaskingMarkRegisters::new(registers);
    marks.open_masking_mark(domain, rtdb_store::register::Db(db)).await.unwrap();
    marks.advance_masking_mark(domain, rtdb_store::register::Db(db), at, None, 1).await.unwrap();
}

impl HostedCell {
    /// A cell whose writers stamp transactions with `clock`.
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self::open(clock, None, None)
    }

    /// A cell every node of which counts the time of `effects`. Its keepers count that of the runtime.
    pub fn simulated(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, effects: &rtdb_effects::Effects) -> Self {
        Self::open(clock, None, Some(effects))
    }

    /// A cell that keeps its records in `registers`, and its collection the reclaim registers and fork staging.
    pub fn reclaiming_in(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, registers: RegisterStore) -> Self {
        Self::open(clock, Some(registers), None)
    }

    fn open(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, registers: Option<RegisterStore>,
        simulated: Option<&rtdb_effects::Effects>,
    ) -> Self {
        let effects = simulated.cloned().unwrap_or_else(rtdb_effects::system::effects);
        let settings = Self::settings(clock, &effects, 64 << 20, 1 << 20);
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings_on(lease.clone(), rtdb_keys::keyrings::key_runtime(&effects)).expect("a key home in memory opens");
        let setup = HostedCellSetup {
            settings, keepers: CellLogs::keepers(&effects), lease, keyrings,
            merge_config: MergeConfig::new(std::env::temp_dir()), derived: DerivedKinds::default(),
        };
        let (cell, ()) = Self::assemble(setup, &effects, |space| {
            let records = ControlRecords::on(registers.clone().unwrap_or_else(RegisterStore::in_memory));
            let collection = registers.unwrap_or_else(|| RegisterStore::new(space));
            (records, collection, PoolPorts::isolated(), ())
        }, |jobs, _| jobs);
        cell
    }

    pub fn settings(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, effects: &rtdb_effects::Effects,
        memory_bytes: usize, buffer_bytes: usize,
    ) -> DatabaseSettings {
        DatabaseSettings {
            log_quota_bytes: None,
            staging_stock_bytes: 64 << 20,
            monotonic: Arc::clone(effects.monotonic()),
            wall: rtdb_effects::manual::ClosureWall::over(clock),
            limits: Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: MemoryBudget::new(memory_bytes),
            buffer_bytes,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::lineage::fork_fence::FENCE_LEASE,
        }
    }

    /// The reporter and the host both use the same due queue and the collection shares its registers.
    pub fn reporting(setup: HostedCellSetup, effects: &rtdb_effects::Effects) -> (Self, DueStore) {
        Self::assemble(setup, effects, |space| {
            let due = DueStore::new(space);
            let records = due.control_records();
            let collection = records.store().clone();
            let ports = PoolPorts {
                due_reporter: Some(CellDueReporter::new(
                    due.clone(), CellLogs::cell(), rtdb_store::register::Pool::new(CellLogs::scope().pool.name.as_str()), "hosted-cell",
                )),
                ..PoolPorts::isolated()
            };
            (records, collection, ports, due)
        }, |jobs, opener| jobs.with_head_codec(opener.head_codec()))
    }

    fn assemble<R>(
        setup: HostedCellSetup, effects: &rtdb_effects::Effects,
        connect: impl FnOnce(rtdb_blob::RegisterSpace) -> (ControlRecords, RegisterStore, PoolPorts, R),
        configure: impl FnOnce(DomainJobs, &DatabaseOpener) -> DomainJobs,
    ) -> (Self, R) {
        let HostedCellSetup { settings, keepers, lease, keyrings, merge_config, derived } = setup;
        let memory = Arc::clone(&settings.memory);
        let leaf = MemoryBlobStore::new("test");
        let (opened, retirement) = leaf
            .open_with_retirement(effects.monotonic().clone(), effects.entropy().clone(), &StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keyrings, PlaintextTier::Off).expect("a unit store opens over the leaf");
        let (keys, key_retirement) = LocalKeyService::new(Arc::clone(units.keys().entropy())).with_retirement();
        let domain = StorageDomain::new("test").unwrap();
        let recorder = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let incidents: Arc<dyn rtdb_observe::IncidentSink> = recorder.clone();
        let (records, registers, ports, connected) = connect(spaces.registers);
        let standings = Arc::new(CellStandings::new(CellLogs::cell(), records.clone()));
        let collection = Arc::new(rtdb_erasure::DomainCollection::new(
            ByReachability::new(key_retirement),
            rtdb_erasure::CollectionParts {
                cell: CellLogs::cell(),
                domain: domain.clone(),
                units: units.clone(),
                keys: keys.clone(),
                options: rtdb_erasure::ErasureOptions::new(settings.pass_resources(), Duration::from_secs(5 * 60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES),
                registers,
                incidents: Arc::clone(&incidents),
                terminals: None,
                objects: ObjectRetirement::new(Arc::new(retirement)),
                standings: standings.clone(),
            },
        ).unwrap());
        let marks = RegisterStore::in_memory();
        let masking_marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            marks.clone(), domain.as_str().to_owned(),
            Arc::clone(units.keys().clock()),
        );
        let opener = DatabaseOpener::new(OpenerParts {
            log: CellLogs::observer_of(&keepers),
            place: CellLogs::place(),
            standings,
            interpreters: rtdb_writer::OpenerInterpreters::aligned(),
            domain: domain.clone(),
            units: units.clone(),
            keys,
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::default()),
            incidents,
            reclaim: collection.clone(),
            ports: PoolPorts { masking_marks: Some(masking_marks), ..ports },
        }).expect("fresh root cache");
        let jobs = DomainJobs::new(
            merge_config,
            domain, units, Arc::clone(opener.page_cache()), Arc::clone(&settings.lineage_secrets), collection.clone(),
            derived, Arc::clone(&memory),
            Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), opener.masking_marks().cloned(),
        );
        let jobs = Arc::new(configure(jobs, &opener));
        let store = Arc::clone(opener.store());
        let logs = CellLogs::new(opener, jobs, store, records, keepers);
        (Self { memory, buffers: logs.storage().buffers(), logs, collection, lease, marks, leaf, incidents: recorder }, connected)
    }

    /// The same cell, whose writers opened from here on run under the cell bound `erase_inflight`.
    pub fn with_erase_inflight(&self, erase_inflight: rtdb_fold_core::erasure::EraseInflight) -> Self {
        let logs = self.logs.with_storage(self.logs.storage().clone().with_erase_inflight(erase_inflight));
        Self { logs, ..self.clone() }
    }

    /// Direct provider access for tests of object loss and corruption.
    pub fn leaf(&self) -> &Arc<MemoryBlobStore> { &self.leaf }

    pub fn take_incidents(&self) -> Vec<rtdb_observe::Incident> { self.incidents.take() }

    pub fn keepers(&self) -> &CellKeepers { self.logs.keeper_clocks() }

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

    /// The records of the cell, with the standing of every database.
    pub fn records(&self) -> ControlRecords { self.logs.records().clone() }

    /// Moves the clock of every keeper on to `micros`. It goes on from there.
    pub fn set_time(&self, micros: i64) { self.logs.set_time(micros); }

    pub fn observer_log(&self) -> Arc<dyn rtdb_log::RtdbLog> {
        self.logs.observer_log()
    }

    /// The collection, disposal and erase passes over the cell's domain, deleting through the leaf's retirement.
    pub fn collector(&self) -> Collector {
        let storage = self.collection.erasure_for(&self.logs.storage().domain_floor());
        Collector::over(&storage, self.logs.observer_log())
    }

    /// The logs and standings of the cell's databases.
    pub fn logs(&self) -> &CellLogs {
        &self.logs
    }

    /// Creates `db_id` parked on the empty root.
    pub async fn create(&self, db_id: Uuid) {
        self.logs.create(db_id).await.unwrap();
    }

    /// Node `node`'s writer of `db_id` ([`CellLogs::writer`]).
    pub async fn writer(&self, db_id: Uuid, node: u8) -> WriterHandle { self.try_writer(db_id, node).await.unwrap() }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: SeatGrant) -> WriterHandle {
        self.logs.writer_with_grant(db_id, node, grant).await.unwrap()
    }

    /// [`Self::writer`], for a test of an open that is refused.
    pub async fn try_writer(&self, db_id: Uuid, node: u8) -> Result<WriterHandle> { self.logs.writer(db_id, node).await }

    /// Parks `db_id` under its writer `writer`.
    pub async fn park(&self, db_id: Uuid, writer: &WriterHandle) -> ColdParked { self.logs.park(db_id, writer).await.unwrap() }

    /// A reader of `db_id` that never appends ([`CellLogs::reader`]).
    pub async fn reader(&self, db_id: Uuid) -> WriterHandle { self.logs.reader(db_id).await.unwrap() }
}
