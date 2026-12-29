//! One test cell for Multi serving: databases placed on in-process keepers, over a storage domain opened at a memory
//! provider leaf with its key service, keyrings and masking marks.

use std::{sync::Arc, time::Duration};

use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
use rtdb_erasure::{ByReachability, Collector};
use rtdb_catalog::Limits;
use rtdb_keys::{keyrings::UnitKeyrings, memory::{LocalKeyService, ManualLeaseClock}};
use rtdb_cell::{maintenance::due_store::DueStore, standings::CellStandings, test_support::{cell_logs::CellLogs, keepers::CellKeepers}};
use {
    rtdb_domain::storage_domain::StorageDomain,
    rtdb_keys::keyrings::L_KEY, rtdb_unit_store::{cache::BufferPool, retirement::ObjectRetirement, unit_store::{PlaintextTier, UnitStore}},
};
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_writer::{ColdParked, DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, WriterHandle};
use uuid::Uuid;
use rtdb_budget::memory::MemoryBudget;

pub const DEFAULT_MEMORY_BYTES: usize = 64 << 20;

/// How far [`HostedCell::witness_before`] stays below the time that it is given. The clocks go on while a test runs.
const BEFORE: i64 = 1_000_000;

/// Passive: one cell's databases, logged on in-process keepers ([`CellLogs`]) and stored in one storage domain opened
/// at a [`MemoryBlobStore`] leaf through [`UnitStore::open_provider`], with the lease clock its keyrings and masking
/// marks are leased on.
pub struct HostedCell {
    pub memory: Arc<MemoryBudget>,
    pub buffers: Arc<BufferPool>,
    keepers: CellKeepers,
    logs: CellLogs,
    /// The registers of the cell, which hold the standing of every database.
    registers: DueStore,
    /// The domain's collection, which deletes through the leaf's retirement.
    collection: Arc<rtdb_erasure::DomainCollection>,
    /// The provider leaf the domain is opened at, for a test that loses objects past the domain's retirement.
    leaf: Arc<MemoryBlobStore>,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualLeaseClock>,
    /// The erasure incidents the domain's collection and writers record.
    incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
}

impl HostedCell {
    /// A cell whose writers stamp transactions with `clock`.
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self::with_memory(clock, DEFAULT_MEMORY_BYTES)
    }

    pub fn with_memory(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, memory_bytes: usize) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings(lease.clone()).expect("a key home in memory opens");
        Self::configured(clock, &rtdb_effects::system::effects(), lease, keyrings, memory_bytes, None)
    }

    pub fn with_merge_config(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
        memory_bytes: usize,
        merge_config: rtdb_maintenance::MergeConfig,
    ) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings(lease.clone()).expect("a key home in memory opens");
        Self::configured(clock, &rtdb_effects::system::effects(), lease, keyrings, memory_bytes, Some(merge_config))
    }

    /// A cell every node of which counts the time of `effects`. Its keepers count that of the runtime.
    pub fn simulated(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
        effects: &rtdb_effects::Effects,
        memory_bytes: usize,
        merge_config: Option<rtdb_maintenance::MergeConfig>,
    ) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings_on(lease.clone(), rtdb_keys::keyrings::key_runtime(effects)).expect("a key home in memory opens");
        Self::configured(clock, effects, lease, keyrings, memory_bytes, merge_config)
    }

    pub fn with_keyrings(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
        lease: Arc<ManualLeaseClock>,
        keyrings: Arc<UnitKeyrings>,
    ) -> Self {
        Self::configured(clock, &rtdb_effects::system::effects(), lease, keyrings, DEFAULT_MEMORY_BYTES, None)
    }

    fn configured(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, effects: &rtdb_effects::Effects, lease: Arc<ManualLeaseClock>,
        keyrings: Arc<UnitKeyrings>, memory_bytes: usize, merge_config: Option<rtdb_maintenance::MergeConfig>,
    ) -> Self {
        struct ClosureWall(Arc<dyn Fn() -> Timestamp + Send + Sync>);
        impl bijection_effects::WallClock for ClosureWall {
            fn now(&self) -> bijection_effects::WallTime {
                bijection_effects::WallTime::from_micros((self.0)().0)
            }
        }
        let memory = MemoryBudget::new(memory_bytes);
        let settings = DatabaseSettings {
            staging_stock_bytes: 64 << 20,
            monotonic: Arc::clone(effects.monotonic()),
            wall: Arc::new(ClosureWall(clock)),
            limits: Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: Arc::clone(&memory),
            // A sparse page and its aggregate can retain several Arrow sections at once.
            buffer_bytes: 32 << 20,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::lineage::fork_fence::FENCE_LEASE,
        };
        let keepers = CellKeepers::new(
            &CellLogs::scope(),
            settings.wall.now().as_micros().max(3_600_000_000),
            effects.clone(),
        );
        Self::from_settings(settings, keepers, effects, lease, keyrings, merge_config)
    }

    /// A cell under the settings of a placed node, whose keepers' clocks start at the time of `clock`.
    pub fn placed(clock: Arc<dyn bijection_effects::WallClock>) -> Self {
        let effects = rtdb_effects::system::effects();
        let keepers = CellKeepers::new(&CellLogs::scope(), clock.now().as_micros(), effects.clone());
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings(lease.clone()).expect("a key home in memory opens");
        let settings = DatabaseSettings::placed(
            Arc::clone(effects.monotonic()), clock, MemoryBudget::new(rtdb_budget::memory::DEFAULT_EXECUTION_MEMORY_BYTES),
            Arc::new(rtdb_keys::memory::FixedLineageSecret), rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
        );
        Self::from_settings(settings, keepers, &effects, lease, keyrings, None)
    }

    fn from_settings(
        settings: DatabaseSettings, keepers: CellKeepers, effects: &rtdb_effects::Effects, lease: Arc<ManualLeaseClock>,
        keyrings: Arc<UnitKeyrings>, merge_config: Option<rtdb_maintenance::MergeConfig>,
    ) -> Self {
        let memory = Arc::clone(&settings.memory);
        let leaf = MemoryBlobStore::new("test");
        let (opened, retirement) = leaf
            .open_with_retirement(Arc::clone(effects.monotonic()), Arc::clone(effects.entropy()), &StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keyrings, PlaintextTier::Off).expect("a unit store opens over the leaf");
        let (keys, key_retirement) = LocalKeyService::new(units.keys().entropy().clone()).with_retirement();
        let domain = StorageDomain::new("test").unwrap();
        let recorder = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let incidents: Arc<dyn rtdb_observe::IncidentSink> = recorder.clone();
        let registers = DueStore::new(spaces.registers);
        let records = registers.control_records();
        let standings = Arc::new(CellStandings::new(CellLogs::cell(), records.clone()));
        let collection = Arc::new(rtdb_erasure::DomainCollection::new(
            ByReachability::new(key_retirement),
            rtdb_erasure::CollectionParts {
                cell: CellLogs::cell(),
                domain: domain.clone(),
                units: units.clone(),
                keys: keys.clone(),
                options: rtdb_erasure::ErasureOptions::new(settings.pass_resources(), Duration::from_secs(5 * 60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES),
                registers: records.store().clone(),
                incidents: Arc::clone(&incidents),
                terminals: None,
                objects: ObjectRetirement::new(Arc::new(retirement)),
                standings: standings.clone(),
            },
        ).unwrap());
        let masking_marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            rtdb_store::register::RegisterStore::in_memory(), domain.as_str().to_owned(),
            Arc::clone(units.keys().clock()),
        );
        let ports = PoolPorts {
            masking_marks: Some(masking_marks),
            due_reporter: Some(rtdb_cell::maintenance::due_runner::CellDueReporter::new(
                registers.clone(),
                CellLogs::cell(),
                rtdb_store::register::Pool::new(CellLogs::scope().pool.name.as_str()),
                "hosted-cell",
            )),
            ..PoolPorts::isolated()
        };
        let opener = DatabaseOpener::new(OpenerParts {
            log: CellLogs::observer_of(&keepers),
            place: CellLogs::place(),
            standings,
            interpreters: rtdb_writer::OpenerInterpreters::aligned(),
            domain: domain.clone(),
            units: units.clone(),
            keys,
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached()),
            incidents,
            reclaim: collection.clone(),
            ports,
        }).expect("fresh root cache");
        let jobs = rtdb_maintenance::jobs::DomainJobs::new(
            merge_config.unwrap_or_else(|| rtdb_maintenance::MergeConfig::new(std::env::temp_dir())),
            domain, units, Arc::clone(opener.page_cache()), Arc::clone(&settings.lineage_secrets), collection.clone(),
            rtdb_engine::node_assembly::default_derived_kinds(), Arc::clone(&memory),
            Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), opener.masking_marks().cloned(),
        ).with_head_codec(opener.head_codec());
        let jobs = Arc::new(jobs);
        let store = Arc::clone(opener.store());
        let logs = CellLogs::new(opener, jobs, store, records, keepers.clone());
        Self { memory, buffers: logs.storage().buffers(), keepers, logs, registers, collection, leaf, lease, incidents: recorder }
    }

    /// The same cell, whose writers opened from here on run under the cell bound `erase_inflight`.
    pub fn with_erase_inflight(&self, erase_inflight: rtdb_fold_core::erasure::EraseInflight) -> Self {
        let logs = self.logs.with_storage(self.logs.storage().clone().with_erase_inflight(erase_inflight));
        Self {
            memory: Arc::clone(&self.memory), buffers: Arc::clone(&self.buffers), keepers: self.keepers.clone(), logs, registers: self.registers.clone(), collection: Arc::clone(&self.collection), leaf: Arc::clone(&self.leaf),
            lease: Arc::clone(&self.lease), incidents: Arc::clone(&self.incidents),
        }
    }

    /// Lets time pass every write sent so far, so that an erase sent next has its stamp.
    pub fn pass_writes(&self) { self.logs.pass_writes(); }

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

    /// The domain's job planning and building, which the cell's writers' job loops dispatch.
    pub fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> {
        self.logs.jobs()
    }

    /// The storage domain's objects as a node reads and writes them: units sealed under their keyrings, root objects
    /// and registers in their own spaces of the leaf.
    pub fn store(&self) -> &Arc<UnitStore> {
        self.logs.storage().store()
    }

    /// The row units (`~objects/…`) the leaf holds, by the keys the domain names them with.
    pub async fn stored_units(&self) -> std::collections::BTreeSet<rtdb_blob::ObjectKey> {
        let space = rtdb_blob::ObjectKey::new(rtdb_blob::FamilySpace::Unit.prefix()).unwrap();
        let prefix = space.join(&rtdb_blob::ObjectKey::new("~objects").unwrap()).unwrap();
        let ctx = rtdb_blob::ReadContext::foreground();
        let listed = rtdb_blob::list_all(self.leaf.as_ref(), Some(&prefix), rtdb_blob::DEFAULT_LIST_PAGE_LIMIT, &ctx).await.unwrap();
        listed.into_iter().map(|meta| meta.key.strip_prefix(&space).unwrap()).collect()
    }

    /// The objects of the leaf that still give `needle` to whoever can read the domain: by their stored bytes, or by a page
    /// that still opens under its keyring. A page whose key is gone gives nothing. The writer compresses no page, so the
    /// opened bytes hold every value as it was written. Keeper logs lie outside the leaf.
    pub async fn objects_holding(&self, needle: &[u8]) -> std::collections::BTreeSet<String> {
        use rtdb_blob::BlobStore as _;
        let holds = |bytes: &[u8]| bytes.windows(needle.len()).any(|window| window == needle);
        let ctx = rtdb_blob::ReadContext::foreground();
        let mut found = std::collections::BTreeSet::new();
        for meta in rtdb_blob::list_all(self.leaf.as_ref(), None, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT, &ctx).await.unwrap() {
            if holds(&self.leaf.read(&meta.key, None, &ctx).await.unwrap()) { found.insert(meta.key.to_string()); }
        }
        for unit in self.stored_units().await {
            let header = self.store().header_of(&unit).await.unwrap();
            let reader = self.store().unit_reader(&unit).await.unwrap();
            // A value can cross a page boundary, so each page is searched with the end of the page before it.
            let mut tail = Vec::new();
            for page in 0..header.page_count() {
                let Ok(opened) = reader.read(header.page_range(page).unwrap()).await else { tail.clear(); continue; };
                tail.extend_from_slice(&opened);
                if holds(&tail) { found.insert(unit.to_string()); }
                tail.drain(..tail.len().saturating_sub(needle.len() - 1));
            }
        }
        found
    }

    /// Deletes each of `units` from the leaf past the domain's retirement: objects lost under the cell's readers.
    pub async fn lose_units(&self, units: &std::collections::BTreeSet<rtdb_blob::ObjectKey>) {
        use rtdb_blob::BlobStore as _;
        let space = rtdb_blob::ObjectKey::new(rtdb_blob::FamilySpace::Unit.prefix()).unwrap();
        let ctx = rtdb_blob::ReadContext::foreground();
        for unit in units {
            let key = space.join(unit).unwrap();
            let meta = self.leaf.head(&key, &ctx).await.unwrap();
            assert!(self.leaf.delete_tagged(&key, &meta.tag).await.unwrap().is_deleted(), "{unit} is lost");
        }
    }

    /// Reads the raw sealed bytes of `unit` directly from the underlying provider leaf.
    pub async fn read_unit_leaf_bytes(&self, unit: &rtdb_blob::ObjectKey) -> bytes::Bytes {
        use rtdb_blob::BlobStore as _;
        let key = rtdb_blob::ObjectKey::new(rtdb_blob::FamilySpace::Unit.prefix()).unwrap().join(unit).unwrap();
        let ctx = rtdb_blob::ReadContext::foreground();
        self.leaf.read(&key, None, &ctx).await.unwrap()
    }

    /// Overwrites the raw sealed bytes of `unit` directly in the underlying provider leaf and
    /// invalidates any cached decoded views for `unit` so subsequent reads observe the mutated bytes.
    pub async fn overwrite_unit_leaf_bytes(&self, unit: &rtdb_blob::ObjectKey, bytes: bytes::Bytes) {
        use rtdb_blob::{BlobStore as _, ReplaceOutcome};
        let key = rtdb_blob::ObjectKey::new(rtdb_blob::FamilySpace::Unit.prefix()).unwrap().join(unit).unwrap();
        let ctx = rtdb_blob::ReadContext::foreground();
        let meta = self.leaf.head(&key, &ctx).await.unwrap();
        assert!(
            matches!(self.leaf.replace(&key, &meta.tag, bytes).await.unwrap(), ReplaceOutcome::Replaced(_)),
            "failed to overwrite leaf bytes for {unit}"
        );
        self.buffers.invalidate(unit).await.unwrap();
    }

    /// The keepers of the cell, for a test clock that has to move theirs with it.
    pub fn keepers(&self) -> &CellKeepers { &self.keepers }

    /// Moves the clock of every keeper on to `micros`, where it does not read more already. It goes on from there.
    pub fn reach_time(&self, micros: i64) { reach_time(&self.keepers, micros); }

    /// Moves the clocks so far that the keepers witness a time less than [`BEFORE`] below `at`, and nothing of `at` itself.
    pub async fn witness_before(&self, at: Timestamp) { self.witness_upper(at.0 - BEFORE).await; }

    /// Moves the clocks so far that `at` lies in the time that the keepers witness, above its lower bound.
    pub async fn witness_reaches(&self, at: Timestamp) { self.witness_upper(at.0).await; }

    async fn witness_upper(&self, upper: i64) {
        let ahead = self.observer_log().time_window().await.unwrap().upper().0 - self.keepers.now();
        self.keepers.set_time(upper - ahead);
    }

    /// Moves the clocks so far that all the time that the keepers witness lies past `at`.
    pub async fn witness_past(&self, at: Timestamp) {
        let window = self.observer_log().time_window().await.unwrap();
        self.reach_time(at.0 + (window.upper().0 - window.lower().timestamp().0));
    }

    /// The registers of the cell, which hold the standing of every database.
    pub fn registers(&self) -> &DueStore { &self.registers }

    pub fn records(&self) -> rtdb_cell_registers::records::ControlRecords { self.registers.control_records() }

    pub fn observer_log(&self) -> Arc<dyn rtdb_log::RtdbLog> {
        self.logs.observer_log()
    }

    /// The collection, disposal and erase passes over the cell's domain, deleting through the leaf's retirement.
    pub fn collector(&self) -> Collector {
        let storage = self.collection.erasure_for(&self.logs.storage().domain_floor());
        Collector::over(&storage, self.logs.observer_log())
    }

    /// Run the same held-answer traversal with the domain collector's authority.
    pub async fn purge_held_answers(&self, db: Uuid, reaches: impl Fn(&[u8]) -> Result<bool>) -> Result<()> {
        let storage = self.collection.erasure_for(&self.logs.storage().domain_floor());
        rtdb_reclaim_ledger::held_answers::HeldAnswers::new(self.store().ephemeral_custody(), db, storage.object_names(db).await?)
            .purge_matching(self.store(), storage.object_retirement(), |_, body| reaches(body)).await
    }

    /// The erasure incidents recorded since the last call, taken.
    pub fn take_incidents(&self) -> Vec<rtdb_observe::Incident> {
        self.incidents.take()
    }

    /// The domain's collection audit of `db_id`, read at once: it never deletes or starts a pass.
    pub async fn audit(&self, db_id: Uuid) -> Result<rtdb_erasure::Audit> {
        let storage = self.collection.erasure_for(&self.logs.storage().domain_floor());
        rtdb_erasure::Reclamation::over(&storage, self.logs.observer_log()).audit_for_test(db_id).await
    }

    /// One collection pass of `db_id` over the cell's domain ([`rtdb_erasure::Reclamation::collect_db`]), read through the
    /// observer's log: what the reclamation liveness oracle runs to quiescence.
    pub async fn collect(&self, db_id: Uuid) -> Result<rtdb_erasure::Collected> {
        let storage = self.collection.erasure_for(&self.logs.storage().domain_floor());
        self.collection.reclamation(&storage, self.logs.observer_log()).collect_db(db_id).await
    }

    /// Runs what a cell runs after the erase at `position` of `db_id`, which has no fork, until the frames and the images from
    /// before the erase are gone. It takes `db_id` over and leaves it parked.
    pub async fn settle_erase(&self, db_id: Uuid, position: u64) {
        use rtdb_erasure::Standing;

        let mut held = String::new();
        for _ in 0..10 {
            self.collector().run_erasures(db_id).await.unwrap();
            let writer = self.writer(db_id, 1).await;
            writer.retained_root(None).await.unwrap();
            self.park(db_id, &writer).await;
            drop(writer);
            // Longer than every lease. All rounds together stay inside the history window.
            let now = self.observer_log().time_window().await.unwrap().upper().0;
            self.reach_time(now + 100_000_000_000);
            self.past_lease();
            self.collect(db_id).await.unwrap();
            let (collector, log) = (self.collector(), self.observer_log());
            let frames = collector.review_frames(log.as_ref(), db_id, db_id, position).await.unwrap();
            let images = collector.review_images(db_id, db_id, position).await.unwrap();
            if matches!((&frames, &images), (Standing::Settled, Standing::Settled)) { return; }
            held = format!("frames {frames:?}, images {images:?}");
        }
        panic!("the erase at {position} of {db_id} is still held: {held}");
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
    pub async fn writer(&self, db_id: Uuid, node: u8) -> WriterHandle {
        self.try_writer(db_id, node).await.unwrap()
    }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: rtdb_writer::SeatGrant) -> WriterHandle {
        self.logs.writer_with_grant(db_id, node, grant).await.unwrap()
    }

    /// [`Self::writer`], for a test of an open that is refused.
    pub async fn try_writer(&self, db_id: Uuid, node: u8) -> Result<WriterHandle> {
        self.logs.writer(db_id, node).await
    }

    /// Parks `db_id` under its writer `writer`.
    pub async fn park(&self, db_id: Uuid, writer: &WriterHandle) -> ColdParked { self.logs.park(db_id, writer).await.unwrap() }

    /// Parks `db_id`, whose writer a seat has: node `node` takes the log over and parks it.
    pub async fn take_over_and_park(&self, db_id: Uuid, node: u8) {
        let writer = self.writer(db_id, node).await;
        self.park(db_id, &writer).await;
    }

    /// A reader of `db_id` that never appends ([`CellLogs::reader`]).
    pub async fn reader(&self, db_id: Uuid) -> WriterHandle {
        self.logs.reader(db_id).await.unwrap()
    }
}

/// Moves the clock of every keeper on to `micros`, where it does not read more already. It goes on from there.
pub fn reach_time(keepers: &CellKeepers, micros: i64) { keepers.set_time(micros.max(keepers.now())); }
