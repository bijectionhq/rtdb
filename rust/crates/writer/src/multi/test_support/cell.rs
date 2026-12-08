use rtdb_erasure::{ByReachability, Collected, ErasureOptions, ErasureStorage, ParkedFloorReader, Reclamation};
use rtdb_fold_persisted::{catalog::roots::FollowedSuccessors, catalog::Successors};
use rtdb_unit_store::{ObjectStore, unit_store::UnitStore};

use super::faulty_store::FaultyStore;
use crate::reclaim::DomainReclaim;

use rtdb_store::ObjectStore as _;
use std::{sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};

use logkeeper_contract::Lsn;
use rtdb_unit_store::crypt::StorageDomain;
use rtdb_fold_persisted::catalog::Limits;
use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock};
use rtdb_store::memory::MemoryStore;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use uuid::Uuid;

use rtdb_fold_persisted::placed_roots::{ForkCut};
use crate::{DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, multi::WriterCore};

use crate::cell_logs::CellLogs;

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

/// Adapts [`FaultyStore`] to [`rtdb_unit_store::ObjectStore`].
struct FaultyUnitStore(Arc<FaultyStore>);

impl FaultyUnitStore {
    fn new(inner: Arc<FaultyStore>) -> Arc<dyn rtdb_unit_store::ObjectStore> {
        Arc::new(Self(inner))
    }
}

#[async_trait::async_trait]
impl rtdb_store::ObjectStore for FaultyUnitStore {
    async fn head(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<rtdb_store::StoredObject> { self.0.head(key).await }
    async fn head_fresh(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<rtdb_store::StoredObject> { self.0.head_fresh(key).await }
    async fn read_object(&self, key: &rtdb_blob::key::ObjectKey, read: rtdb_store::ObjectRead<'_>) -> rtdb_blob::error::Result<bytes::Bytes> { self.0.read_object(key, read).await }
    async fn get_tail(&self, key: &rtdb_blob::key::ObjectKey, length: u64) -> rtdb_blob::error::Result<(u64, bytes::Bytes)> { self.0.get_tail(key, length).await }
    async fn get_tagged(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> { self.0.get_tagged(key).await }
    async fn put_if(&self, key: &rtdb_blob::key::ObjectKey, bytes: bytes::Bytes, condition: rtdb_store::Condition, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<rtdb_store::PutOutcome> { self.0.put_if(key, bytes, condition, staging).await }
    async fn put_file(&self, key: &rtdb_blob::key::ObjectKey, source: &std::path::Path, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<()> { self.0.put_file(key, source, staging).await }
    async fn list(&self, directory: Option<&rtdb_blob::key::ObjectKey>) -> rtdb_blob::error::Result<Vec<rtdb_store::StoredObject>> { self.0.list(directory).await }
    async fn list_page(&self, directory: &rtdb_blob::key::ObjectKey, after: Option<&rtdb_blob::key::ObjectKey>, limit: usize) -> rtdb_blob::error::Result<Vec<rtdb_store::StoredObject>> { self.0.list_page(directory, after, limit).await }
    async fn delete(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<()> { self.0.delete(key).await }
}

impl rtdb_unit_store::ReservedReads for FaultyUnitStore {
    fn permits_shared_read_cache(&self) -> bool { true }
}

#[async_trait::async_trait]
impl rtdb_unit_store::ObjectStore for FaultyUnitStore {
    async fn put_unit(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: bytes::Bytes) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
        let stored = rtdb_unit_store::StoredUnit { sha256: rtdb_store::sha256(&bytes), length: bytes.len() as u64, sealed: None };
        self.0.put(name.key(), bytes).await?;
        Ok(stored)
    }
    async fn put_unit_file(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &std::path::Path) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
        let path = source.to_path_buf();
        let (sha256, length) = tokio::task::spawn_blocking(move || rtdb_store::file_sha256(&path))
            .await
            .map_err(|error| rtdb_blob::error::Error::Task(error.to_string()))??;
        self.0.put_file(name.key(), source, rtdb_store::UploadStaging::Plain).await?;
        Ok(rtdb_unit_store::StoredUnit { sha256, length, sealed: None })
    }
}

/// One cell: a head register, a domain store and key service, and a clock the test moves.
pub struct Cell {
    pub logs: CellLogs,
    pub store: Arc<MemoryStore>,
    /// The domain storage's store: `store` behind a fault the tests arm ([`FaultyStore::fail_next_put`]).
    pub faults: Arc<FaultyStore>,
    pub time: Arc<AtomicI64>,
    pub keyrings: Arc<UnitKeyrings>,
    pub storage: DatabaseOpener,
    /// The domain's job planning and building, over the storage's units.
    pub jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    pub marks: Arc<Marks>,
    pub passes: ErasureStorage,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualLeaseClock>,
}

/// Keyrings in memory, leased on `clock`.
fn leased_keyrings(clock: &Arc<ManualLeaseClock>) -> Arc<UnitKeyrings> {
    futures::executor::block_on(rtdb_keys::memory::memory_keyrings(clock.clone())).expect("a key home in memory opens")
}

impl Cell {
    /// How many reads of row units (`~objects/…`) the cell's store has answered.
    pub fn row_reads(&self) -> u64 {
        self.store.reads_under(&rtdb_blob::key::ObjectKey::new("~objects").expect("the row-unit family is a valid key"))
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
        let faults = FaultyStore::over(store.clone());
        let time = Arc::new(AtomicI64::new(10));
        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        let settings = DatabaseSettings {
            monotonic: rtdb_effects::system::monotonic(),
            wall: rtdb_effects::manual::SharedWall::over(Arc::clone(&time)),
            limits,
            fold_meta_limits,
            flush_max_age: Duration::ZERO,
            cache_bytes: 1 << 20,
            memory,
            buffer_bytes: 1 << 20,
            lineage_secrets,
            erase_backlog: crate::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: crate::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: crate::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
        };
        let marks = Arc::new(Marks {
            inner: rtdb_store::memory::MemoryStore::default(), failing: Default::default(),
            reads: Default::default(), suspension_reads: Default::default(),
        });
        let keys = Arc::new(LocalKeyService::default());
        let domain = StorageDomain::new("test").unwrap();
        let incidents: Arc<rtdb_observe::reclaim::ReclaimIncidents> = Arc::default();
        let masking_marks = || rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks::new(
            rtdb_store::directory::Registers::new(marks.clone()), domain.as_str().to_owned(), Arc::clone(keyrings.clock()),
        );
        let registers = rtdb_store::directory::Registers::new(store.clone());
        let passes_opener = DatabaseOpener::new(OpenerParts {
            domain: domain.clone(),
            units: UnitStore::open(store.clone(), Arc::clone(&keyrings), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap(),
            keys: keys.clone(),
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::placed_roots::ParentRoots::cached()),
            incidents: Arc::clone(&incidents),
            reclaim: Arc::new(DomainCollection { reach: ByReachability::without_retirement(), registers: registers.clone() }),
            ports: PoolPorts { masking_marks: Some(masking_marks()), ..PoolPorts::default() },
        });
        let passes = erasure_storage(&passes_opener, registers);
        let storage = DatabaseOpener::new(OpenerParts {
            domain: domain.clone(),
            units: UnitStore::open(FaultyUnitStore::new(faults.clone()), Arc::clone(&keyrings), rtdb_unit_store::unit_store::PlaintextTier::Off).unwrap(),
            keys: keys.clone(),
            settings,
            parent_roots: Arc::new(rtdb_fold_persisted::placed_roots::ParentRoots::cached()),
            incidents,
            reclaim: Arc::new(FixtureCollection(passes.clone())),
            ports: PoolPorts {
                masking_marks: Some(masking_marks()),
                row_deadline_store: Some(rtdb_store::register::RegisterStore::new(Arc::new(rtdb_store::memory::MemoryStore::default()))),
                ..PoolPorts::default()
            },
        });
        let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
            domain, storage.units().clone(), Arc::clone(storage.page_cache()), Arc::clone(&storage.settings().lineage_secrets),
            Arc::new(FixtureCollection(passes.clone())), Default::default(), Arc::clone(&storage.settings().memory),
            storage.settings().erase_ledger_bytes,
        ));
        let logs = CellLogs::new(storage.clone(), Arc::clone(&jobs), store.clone()).with_limits(LIMITS);
        // The keepers witness the cell's time, so timed and funded writes are decided where the test puts the clock.
        logs.set_time(time.load(Ordering::SeqCst));
        Self { logs, store, faults, time, keyrings, storage, jobs, marks, lease, passes }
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
        let mut database = self.storage.reader_state(parent).await.unwrap();
        let cold = database.forks().shared_birth(child, &origin, window, None).await.unwrap();
        put_birth_root(self.store.as_ref(), child, &cold).await.unwrap();
        self.logs.observer(child).adopt_fork(cold.root, cold.basis).await.unwrap();
    }

    /// Node `node`'s writer of `db_id`: it wakes `db_id`, or fails it over from the writer that holds it.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> WriterCore {
        self.logs.writer(db_id, node).await.unwrap()
    }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: crate::SeatGrant) -> WriterCore {
        self.logs.writer_with_grant(db_id, node, grant).await.unwrap()
    }

    pub async fn reader(&self, db_id: Uuid) -> WriterCore {
        self.logs.reader(db_id).await.unwrap()
    }

    /// The position `db_id`'s log has committed.
    pub async fn committed(&self, db_id: Uuid) -> Lsn {
        self.logs.committed(db_id).await.unwrap()
    }

    pub fn keeper_time(&self, db_id: Uuid) -> rtdb_log::KeeperTime {
        self.logs.keeper_time(db_id)
    }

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

struct WriterParkedFloor(DatabaseOpener);

#[async_trait::async_trait]
impl ParkedFloorReader for WriterParkedFloor {
    async fn retention_floor(
        &self,
        log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
        witnessed: Timestamp,
    ) -> Result<rtdb_log::restorable_floor::RestorableFloor> {
        let database = self.0.reader_at_head(log.clone(), head.clone(), self.0.store().as_ref(), None).await?;
        database.retention_floor(Some(witnessed)).await
    }

    async fn retains_terminal_root(&self, _: Uuid, _: u64) -> Result<bool> {
        Ok(false)
    }
}

/// The domain's passes over `opener`'s units, keeping its reclaim registers in `registers`.
fn erasure_storage(opener: &DatabaseOpener, registers: rtdb_store::directory::Registers) -> ErasureStorage {
    let settings = opener.settings();
    ErasureStorage::new(
        opener.domain(),
        Arc::clone(opener.store()),
        Arc::clone(opener.keys()),
        ErasureOptions {
            cache_bytes: settings.cache_bytes,
            memory: Arc::clone(&settings.memory),
            buffer_bytes: settings.buffer_bytes,
            monotonic: Arc::clone(&settings.monotonic),
            wall: Arc::clone(&settings.wall),
            disposal_pace: Duration::from_secs(60),
            lineage_secrets: Arc::clone(&settings.lineage_secrets),
            erase_ledger_bytes: settings.erase_ledger_bytes,
            erase_audit_pages: crate::DEFAULT_ERASE_AUDIT_PAGES,
        },
        rtdb_unit_store::crypt::lineage_secrets::KeyHomeLineageSecrets::new(
            Arc::clone(opener.store()), Arc::clone(opener.units().keys().lineages()),
        ),
        opener.units().clone(),
        registers,
        Arc::clone(opener.incidents()),
        Arc::new(WriterParkedFloor(opener.clone())),
    )
}

/// The passes over whichever opener asks, as the cell's collection runs them.
struct DomainCollection {
    reach: ByReachability,
    registers: rtdb_store::directory::Registers,
}

#[async_trait::async_trait]
impl DomainReclaim for DomainCollection {
    async fn collect(
        &self, opener: &DatabaseOpener, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        self.reach.collect(&erasure_storage(opener, self.registers.clone()), log, head).await
    }

    async fn run_erasures(&self, opener: &DatabaseOpener, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()> {
        self.reach.run_erasures(&erasure_storage(opener, self.registers.clone()), time, issuer).await
    }
}

impl rtdb_maintenance::jobs::SuccessorSource for DomainCollection {
    fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.reach.followed_successors(store, units, db)
    }

    fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        self.reach.successors_through(store, units, db, chain)
    }
}

/// The cell's passes, whichever opener asks: a writer's collection and erasures run over the unfaulted store.
struct FixtureCollection(ErasureStorage);

#[async_trait::async_trait]
impl DomainReclaim for FixtureCollection {
    async fn collect(
        &self, _: &DatabaseOpener, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        ByReachability::without_retirement().collect(&self.0, log, head).await
    }

    async fn run_erasures(&self, _: &DatabaseOpener, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()> {
        ByReachability::without_retirement().run_erasures(&self.0, time, issuer).await
    }
}

impl rtdb_maintenance::jobs::SuccessorSource for FixtureCollection {
    fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
        ByReachability::without_retirement().followed_successors(store, units, db)
    }

    fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        ByReachability::without_retirement().successors_through(store, units, db, chain)
    }
}

/// Collects each database the test fixture names.
pub async fn collect_all(cell: &Cell) -> Collected {
    let mut collected = Collected::default();
    for db in [DATABASE, CHILD, SIBLING, OTHER] {
        let pass = Reclamation::over(&cell.passes, cell.keeper_time(db)).collect_db(&cell.logs.observer(db)).await.unwrap();
        collected.deleted += pass.deleted;
        collected.pending += pass.pending;
    }
    collected
}
