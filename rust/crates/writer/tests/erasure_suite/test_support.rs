//! The erasure unit tests' cell: a head register, a domain store and key service, and a clock the test moves.

use rtdb_store::ObjectStore as _;
use std::{sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};

use logkeeper_contract::Lsn;
use rtdb_unit_store::crypt::StorageDomain;
use rtdb_fold_persisted::catalog::Limits;
use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock}; use rtdb_store::memory::MemoryStore;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use uuid::Uuid;

use rtdb_fold_persisted::placed_roots::{ForkCut};
use rtdb_writer::{DomainOptions, DomainStorage, WriterHandle};

use super::log_cell::LogCell;

struct TestParkedFloor(rtdb_writer::DomainStorage);

#[async_trait::async_trait]
impl rtdb_erasure::ParkedFloorReader for TestParkedFloor {
    async fn retention_floor(
        &self,
        log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
        witnessed: rtdb_value::timestamp::Timestamp,
    ) -> rtdb_value::error::Result<rtdb_log::restorable_floor::RestorableFloor> {
        let database = self.0.reader_at_head(log.clone(), head.clone(), self.0.store().as_ref(), None).await?;
        database.retention_floor(Some(witnessed)).await
    }

    async fn retains_terminal_root(&self, database: uuid::Uuid, through: u64) -> rtdb_value::error::Result<bool> {
        self.0.retains_terminal_root(database, through).await
    }
}

pub(crate) fn erasure_storage(storage: &rtdb_writer::DomainStorage) -> rtdb_erasure::ErasureStorage {
    let options = storage.options();
    rtdb_erasure::ErasureStorage::new(
        storage.domain(),
        std::sync::Arc::clone(storage.store()),
        std::sync::Arc::clone(storage.keys()),
        rtdb_erasure::ErasureOptions {
            cache_bytes: options.cache_bytes,
            memory: std::sync::Arc::clone(&options.memory),
            buffer_bytes: options.buffer_bytes,
            monotonic: std::sync::Arc::clone(&options.monotonic),
            wall: std::sync::Arc::clone(&options.wall),
            disposal_pace: options.disposal_pace,
            lineage_secrets: std::sync::Arc::clone(&options.lineage_secrets),
            erase_ledger_bytes: options.erase_ledger_bytes,
            erase_audit_pages: options.erase_audit_pages,
        },
        storage.families().clone(),
        storage.units().clone(),
        storage.reclaim_registers().clone(),
        std::sync::Arc::clone(storage.incidents()),
        std::sync::Arc::new(TestParkedFloor(storage.clone())),
    )
}

pub(crate) struct TestCollection(pub(crate) rtdb_erasure::ByReachability);

#[async_trait::async_trait]
impl rtdb_writer::Collection for TestCollection {
    async fn dispose(
        &self,
        storage: &rtdb_writer::DomainStorage,
        pool: &rtdb_log::PoolLog,
        ended: rtdb_store::directory::log_ended::LogEnded,
    ) -> rtdb_value::error::Result<rtdb_writer::domain::DisposalStep> {
        let erasure = erasure_storage(storage);
        Ok(match self.0.dispose(&erasure, pool, ended).await? {
            rtdb_erasure::DisposalStep::Gone => rtdb_writer::domain::DisposalStep::Gone,
            rtdb_erasure::DisposalStep::Deferred => rtdb_writer::domain::DisposalStep::Deferred,
            rtdb_erasure::DisposalStep::Remaining { until } => rtdb_writer::domain::DisposalStep::Remaining { until },
        })
    }

    async fn collect_parked(&self, storage: &rtdb_writer::DomainStorage, pool: &rtdb_log::PoolLog, db: uuid::Uuid) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.collect_parked(&erasure, pool, db).await
    }

    async fn close_fork_edge(&self, storage: &rtdb_writer::DomainStorage, parent: &rtdb_log::DatabaseLog, child: uuid::Uuid) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.close_fork_edge(&erasure, parent, child).await
    }

    async fn audit(&self, storage: &rtdb_writer::DomainStorage, time: &rtdb_log::KeeperTime, db: uuid::Uuid) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.audit(&erasure, time, db).await
    }

    async fn page_unfinished_drop(&self, storage: &rtdb_writer::DomainStorage, time: &rtdb_log::KeeperTime, db: uuid::Uuid, deadline: Option<rtdb_value::timestamp::Timestamp>) {
        let erasure = erasure_storage(storage);
        self.0.page_unfinished_drop(&erasure, time, db, deadline).await;
    }

    async fn page_unread_suspension(&self, storage: &rtdb_writer::DomainStorage, time: &rtdb_log::KeeperTime, db: uuid::Uuid, end: u64, erase_by: rtdb_value::timestamp::Timestamp) {
        let erasure = erasure_storage(storage);
        self.0.page_unread_suspension(&erasure, time, db, end, erase_by).await;
    }

    async fn collect(
        &self,
        storage: &rtdb_writer::DomainStorage,
        log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.collect(&erasure, log, head).await
    }

    async fn run_erasures(&self, storage: &rtdb_writer::DomainStorage, time: &rtdb_log::KeeperTime, issuer: uuid::Uuid) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.run_erasures(&erasure, time, issuer).await
    }
}

impl rtdb_maintenance::jobs::SuccessorSource for TestCollection {
    fn followed_successors(
        &self,
        store: std::sync::Arc<dyn rtdb_unit_store::ObjectStore>,
        units: rtdb_unit_store::unit_store::UnitStore,
        database: uuid::Uuid,
    ) -> std::sync::Arc<dyn rtdb_fold_persisted::catalog::roots::FollowedSuccessors> {
        self.0.followed_successors(store, units, database)
    }

    fn successors_through(
        &self,
        store: std::sync::Arc<dyn rtdb_unit_store::ObjectStore>,
        units: rtdb_unit_store::unit_store::UnitStore,
        database: uuid::Uuid,
        chain: &[uuid::Uuid],
    ) -> std::sync::Arc<dyn rtdb_fold_persisted::catalog::Successors> {
        self.0.successors_through(store, units, database, chain)
    }
}


pub const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
pub const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);
pub const SIBLING: Uuid = Uuid::from_u128(0x623456789abcdef0123456789abcdef0);
pub const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);

const LIMITS: rtdb_log::CellLimits = rtdb_log::CellLimits::from_quiet_ms(100, 64 << 20, 1 << 20);

/// The directory's conditional store, whose puts fail while `failing` is set.
pub struct Marks {
    inner: rtdb_store::memory::MemoryStore,
    pub failing: std::sync::atomic::AtomicBool,
    pub reads: std::sync::atomic::AtomicU64,
    pub suspension_reads: std::sync::atomic::AtomicU64,
}

#[async_trait::async_trait]
impl rtdb_store::ObjectStore for Marks {
    async fn get_tagged(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
        if key.as_str().starts_with("masking-mark/") {
            self.reads.fetch_add(1, Ordering::SeqCst);
        }
        if key.as_str().starts_with("suspension/") {
            self.suspension_reads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get_tagged(key).await
    }
    async fn put_if(&self, key: &rtdb_blob::key::ObjectKey, bytes: bytes::Bytes, condition: rtdb_store::Condition, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<rtdb_store::PutOutcome> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(rtdb_blob::error::Error::Remote { key: key.to_string(), message: "The directory is unavailable".into() });
        }
        self.inner.put_if(key, bytes, condition, staging).await
    }
    async fn delete(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<()> { self.inner.delete(key).await }
    async fn list(&self, prefix: Option<&rtdb_blob::key::ObjectKey>) -> rtdb_blob::error::Result<Vec<rtdb_store::StoredObject>> { self.inner.list(prefix).await }
    async fn head(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<rtdb_store::StoredObject> { self.inner.head(key).await }
    async fn read_object(&self, key: &rtdb_blob::key::ObjectKey, read: rtdb_store::ObjectRead<'_>) -> rtdb_blob::error::Result<bytes::Bytes> { self.inner.read_object(key, read).await }
    async fn put_file(&self, key: &rtdb_blob::key::ObjectKey, file: &std::path::Path, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<()> { self.inner.put_file(key, file, staging).await }
}

/// One cell: a head register, a domain store and key service, and a clock the test moves.
pub struct Cell {
    pub logs: LogCell,
    keys: Arc<LocalKeyService>,
    pub store: Arc<MemoryStore>,
    pub time: Arc<AtomicI64>,
    pub keyrings: Arc<UnitKeyrings>,
    pub storage: DomainStorage,
    pub marks: Arc<Marks>,
    /// The clock the cell's keyrings and masking marks are leased on.
    pub lease: Arc<ManualLeaseClock>,
}

/// Keyrings in memory, leased on `clock`.
fn leased_keyrings(clock: &Arc<ManualLeaseClock>) -> Arc<UnitKeyrings> {
    futures::executor::block_on(rtdb_keys::memory::memory_keyrings(clock.clone())).expect("a key home in memory opens")
}

impl Cell {
    pub fn storage_with_options(&self, configure: impl FnOnce(&mut DomainOptions)) -> DomainStorage {
        let mut options = self.storage.options().clone();
        configure(&mut options);
        DomainStorage::new(
            self.storage.domain(), self.store.clone(), self.keys.clone(),
            Arc::clone(&self.keyrings), options, Arc::new(TestCollection(rtdb_erasure::ByReachability::without_retirement())),
        ).unwrap()
            .with_incidents(Arc::clone(self.storage.incidents()))
            .with_masking_marks(rtdb_store::directory::Registers::new(self.marks.clone()))
            .with_row_deadline_store(rtdb_store::register::RegisterStore::new(Arc::new(rtdb_store::memory::MemoryStore::default())))
    }

    pub fn ledger_lists(&self) -> u64 {
        [DATABASE, CHILD].into_iter().map(|issuer| {
            let [entries, revocations, ..] = rtdb_fold_persisted::ledger::erase_ledger::prefixes(self.storage.domain_name(), issuer);
            let directory = |prefix: &str| rtdb_blob::key::ObjectKey::new(prefix).expect("an erase-ledger prefix is a valid key");
            self.store.list_count(&directory(&entries)) + self.store.list_count(&directory(&revocations))
        }).sum()
    }

    /// The cell's store as a node reads it: its units opened under their keyrings.
    pub fn units(&self) -> Arc<dyn rtdb_unit_store::ObjectStore> {
        Arc::new(rtdb_unit_store::unit_store::UnitStore::open(
            self.store.clone(),
            Arc::clone(&self.keyrings),
            rtdb_unit_store::unit_store::PlaintextTier::Off,
        ).unwrap())
    }

    pub fn new() -> Self {
        Self::with_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 })
    }

    pub fn with_limits(limits: Limits) -> Self {
        Self::with_fold_meta_limits(limits, rtdb_fold_persisted::meta::FoldMetaLimits::default())
    }

    pub fn with_fold_meta_limits(limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(limits, fold_meta_limits, Arc::new(rtdb_keys::memory::FixedLineageSecret), leased_keyrings(&lease), lease)
    }

    /// A cell whose databases read their lineage secrets from `secrets`.
    pub fn with_lineage_secrets(secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::FoldMetaLimits::default(), secrets, leased_keyrings(&lease), lease)
    }

    /// A cell whose units are sealed under `keyrings`, leased on a clock of their own that [`Self::past_lease`] does not
    /// move.
    pub fn with_keyrings(keyrings: Arc<UnitKeyrings>) -> Self {
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::FoldMetaLimits::default(), Arc::new(rtdb_keys::memory::FixedLineageSecret), keyrings, Arc::default())
    }

    /// Moves the lease clock on by `L_KEY`, past every masking mark and keyring the cell's node holds.
    pub fn past_lease(&self) {
        self.lease.advance(rtdb_unit_store::keyrings::L_KEY);
    }

    fn with_secrets(
        limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits,
        lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>, keyrings: Arc<UnitKeyrings>, lease: Arc<ManualLeaseClock>,
    ) -> Self {
        let store = Arc::new(MemoryStore::default());
        let time = Arc::new(AtomicI64::new(10));
        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        let options = DomainOptions {
            monotonic: rtdb_effects::system::monotonic(),
            wall: rtdb_effects::manual::SharedWall::over(Arc::clone(&time)),
            limits,
            fold_meta_limits,
            flush_max_age: Duration::ZERO,
            cache_bytes: 1 << 20,
            memory,
            buffer_bytes: 1 << 20,
            disposal_pace: Duration::from_secs(60),
            derived_kinds: Default::default(),
            read_cache: None,
            plaintext_tier: rtdb_unit_store::unit_store::PlaintextTier::Off,
            lineage_secrets,
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
        };
        let marks = Arc::new(Marks {
            inner: rtdb_store::memory::MemoryStore::default(), failing: Default::default(),
            reads: Default::default(), suspension_reads: Default::default(),
        });
        let keys = Arc::new(LocalKeyService::default());
        let storage = DomainStorage::new(StorageDomain::new("test").unwrap(), store.clone(),
            keys.clone(), Arc::clone(&keyrings), options, Arc::new(TestCollection(rtdb_erasure::ByReachability::without_retirement()))).unwrap()
            .with_masking_marks(rtdb_store::directory::Registers::new(marks.clone()))
            .with_row_deadline_store(rtdb_store::register::RegisterStore::new(Arc::new(rtdb_store::memory::MemoryStore::default())));
        let logs = LogCell::new(storage.clone(), store.clone()).with_limits(LIMITS);
        // The keepers witness the cell's time, so timed and funded writes are decided where the test puts the clock.
        logs.log().lock().unwrap().set_time(time.load(Ordering::SeqCst));
        Self { logs, store, keys, time, keyrings, storage, marks, lease }
    }

    /// Ends `db_id`'s log as a drop does: the witness its disposal takes.
    pub async fn end(&self, db_id: Uuid) -> rtdb_store::directory::log_ended::LogEnded {
        self.logs.end(db_id).await.unwrap()
    }

    /// Creates `db_id` born `Cold` on the empty root.
    pub async fn create(&self, db_id: Uuid) {
        self.logs.create(db_id).await.unwrap();
    }

    /// Creates `CHILD` parked on a fork of `parent`'s root published through `at` with top-page digest `root`.
    pub async fn child(&self, parent: Uuid, at: u64, root: [u8; 32]) {
        self.child_for(CHILD, parent, at, root).await;
    }

    /// Creates `CHILD` as `parent`'s declared-loss successor, on its root published through `at`.
    pub async fn loss_successor(&self, parent: Uuid, at: u64, root: [u8; 32]) {
        self.logs.bear_fork(CHILD, parent, at, root, ForkCut::DeclaredLoss { lost: parent }, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
    }

    pub async fn child_for(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32]) {
        self.logs.bear_fork(child, parent, at, root, ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
    }

    /// Creates `child` parked on `parent`'s root read as of `cap`.
    pub async fn capped_child(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32], cap: Timestamp) {
        use rtdb_fold_persisted::placed_roots::{object_at, put_birth_root};
        use rtdb_writer::{ForkOrigin, ForkPoint};
        use logkeeper_contract::RootBasis;

        let inherited = object_at(self.store.as_ref(), parent, Lsn(at)).await.unwrap();
        let window = rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW;
        let depth = inherited.depth().unwrap() + 1;
        let RootBasis::Checkpoint(checkpoint) = inherited.basis else { panic!("expected a fork checkpoint"); };
        let origin = ForkOrigin { point: ForkPoint { at, root, cap: Some(cap), window, depth }, parent: *checkpoint, exact: None, birth_time: Timestamp(self.time.load(Ordering::SeqCst)) };
        let database = self.storage.reader_database(parent).await.unwrap();
        let cold = database.shared_birth(child, &origin, window, None).await.unwrap();
        put_birth_root(self.store.as_ref(), child, &cold).await.unwrap();
        self.logs.observer(child).adopt_fork(cold.root, cold.basis).await.unwrap();
    }

    /// Node `node`'s writer of `db_id`: it wakes `db_id`, or fails it over from the writer that holds it.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> WriterHandle {
        self.logs.writer(db_id, node).await.unwrap()
    }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: rtdb_writer::SeatGrant) -> WriterHandle {
        self.logs.writer_with_grant(db_id, node, grant).await.unwrap()
    }

    pub async fn reader(&self, db_id: Uuid) -> WriterHandle {
        self.logs.reader(db_id).await.unwrap()
    }

    /// The position `db_id`'s log has committed.
    pub async fn committed(&self, db_id: Uuid) -> Lsn {
        self.logs.committed(db_id).await.unwrap()
    }

    pub fn keeper_time(&self, db_id: Uuid) -> rtdb_log::KeeperTime {
        self.logs.keeper_time(db_id)
    }

    pub fn unwitnessed_keeper_time(&self, db_id: Uuid) -> rtdb_log::KeeperTime {
        self.logs.unwitnessed_keeper_time(db_id)
    }

    /// Sets the keepers' clocks so their verified witnessed interval is `[lower, upper]`.
    pub fn set_keeper_interval(&self, lower: i64, upper: i64) {
        self.logs.set_keeper_interval(lower, upper);
    }

    pub fn at(&self, micros: i64) {
        self.time.store(micros, Ordering::SeqCst);
        self.logs.set_keeper_interval(micros, micros);
    }

    /// Moves the clock to `micros` unless it already stands past it, so a write requested then lies within no lead.
    pub fn reach(&self, micros: i64) {
        self.at(micros.max(self.time.load(Ordering::SeqCst)));
    }
}

/// Collects each database the test fixture names.
pub async fn collect_all(cell: &Cell) -> rtdb_erasure::Collected {
    let mut collected = rtdb_erasure::Collected::default();
    let storage = erasure_storage(&cell.storage);
    for db in [DATABASE, CHILD, SIBLING, OTHER] {
        let pass = rtdb_erasure::Reclamation::over(&storage, cell.keeper_time(db)).collect_db(&cell.logs.observer(db)).await.unwrap();
        collected.deleted += pass.deleted;
        collected.pending += pass.pending;
    }
    collected
}
