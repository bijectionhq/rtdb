use rtdb_erasure::{Collected, Reclamation};
use rtdb_fold_persisted::{catalog::roots::FollowedSuccessors, pages::Successors};
use rtdb_unit_store::{ObjectStore, unit_store::UnitStore};
use rtdb_testkit::{FixtureDisposal, WriterCollectionStorage};

use crate::domain::{Collection, DisposalStep};

use rtdb_store::ObjectStore as _;
use std::{sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};

use logkeeper_contract::Lsn;
use rtdb_unit_store::crypt::StorageDomain;
use rtdb_fold_persisted::table_catalog::Limits;
use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_testkit::{keyrings::ManualClock, local_key_service::LocalKeyService, memory_store::MemoryStore};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use uuid::Uuid;

use rtdb_fold_persisted::placed_roots::{ForkCut};
use crate::{DomainOptions, DomainStorage, multi::MultiDatabase};

type LogCell = crate::log_cell::LogCell;

pub const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
pub const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);
pub const SIBLING: Uuid = Uuid::from_u128(0x623456789abcdef0123456789abcdef0);
pub const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);

const LIMITS: rtdb_log::CellLimits = rtdb_log::CellLimits::from_quiet_ms(100, 64 << 20, 1 << 20);

/// Signs the intervals `(lower, upper)` the test queued, in order, repeating the last, over the challenge it is asked.
#[derive(Default)]
pub struct Witnesses(std::sync::Mutex<std::collections::VecDeque<(Timestamp, Timestamp)>>);

impl Witnesses {
    pub fn sign(&self, intervals: &[(i64, i64)]) {
        *self.0.lock().unwrap() = intervals.iter().map(|&(lower, upper)| (Timestamp(lower), Timestamp(upper))).collect();
    }
}

#[async_trait::async_trait]
impl rtdb_log::WitnessSource for Witnesses {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<rtdb_log::SignedTime> {
        let mut queued = self.0.lock().unwrap();
        let (lower, upper) = if queued.len() > 1 { queued.pop_front() } else { queued.front().copied() }
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.clock/unavailable", "No signed time"))?;
        Ok(rtdb_log::SignedTime { challenge, lower, upper })
    }
}

/// The directory's conditional store, whose puts fail while `failing` is set.
pub struct Marks {
    inner: rtdb_testkit::memory_store::MemoryStore,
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
    async fn put_if(&self, key: &rtdb_blob::key::ObjectKey, bytes: bytes::Bytes, condition: rtdb_store::Condition) -> rtdb_blob::error::Result<rtdb_store::PutOutcome> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(rtdb_blob::error::Error::Remote { key: key.to_string(), message: "The directory is unavailable".into() });
        }
        self.inner.put_if(key, bytes, condition).await
    }
    async fn delete(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<()> { self.inner.delete(key).await }
    async fn list(&self, prefix: Option<&rtdb_blob::key::ObjectKey>) -> rtdb_blob::error::Result<Vec<rtdb_store::StoredObject>> { self.inner.list(prefix).await }
    async fn head(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<rtdb_store::StoredObject> { self.inner.head(key).await }
    async fn read_object(&self, key: &rtdb_blob::key::ObjectKey, read: rtdb_store::ObjectRead<'_>) -> rtdb_blob::error::Result<bytes::Bytes> { self.inner.read_object(key, read).await }
    async fn put_file(&self, key: &rtdb_blob::key::ObjectKey, file: &std::path::Path) -> rtdb_blob::error::Result<()> { self.inner.put_file(key, file).await }
}

/// One cell: a head register, a domain store and key service, and a clock the test moves.
pub struct Cell {
    pub time_witnesses: Arc<Witnesses>,
    pub logs: LogCell,
    keys: Arc<LocalKeyService>,
    pub store: Arc<MemoryStore>,
    pub time: Arc<AtomicI64>,
    pub keyrings: Arc<UnitKeyrings>,
    pub storage: DomainStorage,
    pub marks: Arc<Marks>,
    pub passes: rtdb_testkit::WriterCollectionStorage,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualClock>,
}

/// Keyrings in memory, leased on `clock`.
fn leased_keyrings(clock: &Arc<ManualClock>) -> Arc<UnitKeyrings> {
    futures::executor::block_on(rtdb_testkit::keyrings::memory_keyrings(clock.clone())).expect("a key home in memory opens")
}

impl Cell {
    pub fn storage_with_options(&self, configure: impl FnOnce(&mut DomainOptions)) -> DomainStorage {
        let mut options = self.storage.options().clone();
        configure(&mut options);
        DomainStorage::new(
            self.storage.domain(), self.store.clone(), self.keys.clone(),
            Arc::clone(&self.keyrings), options, Arc::new(FixtureCollection(self.passes.clone())),
        ).unwrap()
            .with_witnesses(self.time_witnesses.clone())
            .with_masking_marks(rtdb_store::directory::Registers::new(self.marks.clone()))
            .with_directory_registers(rtdb_store::directory::Registers::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default())))
    }

    pub fn ledger_lists(&self) -> u64 {
        [DATABASE, CHILD].into_iter().map(|issuer| {
            let [entries, revocations, ..] = rtdb_fold_persisted::ledger::erase_ledger::prefixes(self.storage.domain_name(), issuer);
            self.store.list_count(&entries) + self.store.list_count(&revocations)
        }).sum()
    }

    /// The cell's store as a node reads it: its units opened under their keyrings.
    pub fn units(&self) -> Arc<dyn rtdb_unit_store::ObjectStore> {
        Arc::new(rtdb_unit_store::unit_store::UnitStore::new(self.store.clone(), Arc::clone(&self.keyrings)))
    }

    pub fn new() -> Self {
        Self::with_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 })
    }

    pub fn with_limits(limits: Limits) -> Self {
        Self::with_fold_meta_limits(limits, rtdb_fold_persisted::meta::FoldMetaLimits::default())
    }

    pub fn with_fold_meta_limits(limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits) -> Self {
        let lease = Arc::new(ManualClock::default());
        Self::with_secrets(limits, fold_meta_limits, Arc::new(rtdb_testkit::keys::TestLineageSecret), leased_keyrings(&lease), lease)
    }

    /// A cell whose databases read their lineage secrets from `secrets`.
    pub fn with_lineage_secrets(secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>) -> Self {
        let lease = Arc::new(ManualClock::default());
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::FoldMetaLimits::default(), secrets, leased_keyrings(&lease), lease)
    }

    /// A cell whose units are sealed under `keyrings`, leased on a clock of their own that [`Self::past_lease`] does not
    /// move.
    pub fn with_keyrings(keyrings: Arc<UnitKeyrings>) -> Self {
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::FoldMetaLimits::default(), Arc::new(rtdb_testkit::keys::TestLineageSecret), keyrings, Arc::default())
    }

    /// Moves the lease clock on by `L_KEY`, past every masking mark and keyring the cell's node holds.
    pub fn past_lease(&self) {
        self.lease.advance(rtdb_unit_store::keyrings::L_KEY);
    }

    fn with_secrets(
        limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits,
        lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>, keyrings: Arc<UnitKeyrings>, lease: Arc<ManualClock>,
    ) -> Self {
        let store = Arc::new(MemoryStore::default());
        let time = Arc::new(AtomicI64::new(10));
        let clock = Arc::clone(&time);
        let time_witnesses = Arc::new(Witnesses::default());
        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        let options = DomainOptions {
            runtime_clock: &rtdb_testkit::TestHostClock,
            monotonic: rtdb_testkit::monotonic(),
            wall: rtdb_testkit::wall(),
            drift_micros: 5,
            limits,
            fold_meta_limits,
            flush_max_age: Duration::ZERO,
            cache_bytes: 1 << 20,
            memory,
            buffer_bytes: 1 << 20,
            clock: Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))),
            disposal_pace: Duration::from_secs(60),
            derived_kinds: Default::default(),
            search_audit: Arc::new(rtdb_testkit::__search::SearchRunAudit),
            read_cache: None,
            plaintext_cache: None,
            lineage_secrets,
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
        };
        let marks = Arc::new(Marks {
            inner: rtdb_testkit::memory_store::MemoryStore::default(), failing: Default::default(),
            reads: Default::default(), suspension_reads: Default::default(),
        });
        let keys = Arc::new(LocalKeyService::default());
        let passes = rtdb_testkit::collection_fixture(
            store.clone(), keys.clone(), Arc::clone(&keyrings), Arc::clone(&options.memory), Arc::clone(&options.clock),
            Arc::clone(&options.lineage_secrets), rtdb_store::directory::Registers::new(marks.clone()),
            time_witnesses.clone(),
        );
        let storage = DomainStorage::new(StorageDomain::new("test").unwrap(), store.clone(),
            keys.clone(), Arc::clone(&keyrings), options, Arc::new(FixtureCollection(passes.clone()))).unwrap().with_witnesses(time_witnesses.clone())
            .with_masking_marks(rtdb_store::directory::Registers::new(marks.clone()))
            .with_directory_registers(rtdb_store::directory::Registers::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default())));
        let logs = LogCell::new(storage.clone(), store.clone()).with_limits(LIMITS);
        // The keepers witness the cell's time, so timed and funded writes are decided where the test puts the clock.
        logs.log().lock().unwrap().set_time(time.load(Ordering::SeqCst));
        Self { time_witnesses, logs, store, keys, time, keyrings, storage, marks, lease, passes }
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
        let cold = database.forks().shared_birth(child, &origin, window).await.unwrap();
        put_birth_root(self.store.as_ref(), child, &cold).await.unwrap();
        self.logs.observer(child).adopt_fork(cold.root, cold.basis).await.unwrap();
    }

    /// Node `node`'s writer of `db_id`: it wakes `db_id`, or fails it over from the writer that holds it.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> MultiDatabase {
        self.logs.writer(db_id, node).await.unwrap()
    }

    pub async fn reader(&self, db_id: Uuid) -> MultiDatabase {
        self.logs.reader(db_id).await.unwrap()
    }

    /// The position `db_id`'s log has committed.
    pub async fn committed(&self, db_id: Uuid) -> Lsn {
        self.logs.committed(db_id).await.unwrap()
    }

    pub fn at(&self, micros: i64) {
        self.time.store(micros, Ordering::SeqCst);
        self.logs.log().lock().unwrap().set_time(micros);
    }

    /// Moves the clock to `micros` unless it already stands past it, so a write requested then lies within no lead.
    pub fn reach(&self, micros: i64) {
        self.at(micros.max(self.time.load(Ordering::SeqCst)));
    }
}

struct FixtureCollection(WriterCollectionStorage);

#[async_trait::async_trait]
impl Collection for FixtureCollection {
    async fn dispose(&self, _: &DomainStorage, pool: &rtdb_log::PoolLog, ended: rtdb_store::directory::log_ended::LogEnded) -> Result<DisposalStep> {
        Ok(match self.0.dispose(pool, ended).await? {
            FixtureDisposal::Gone => DisposalStep::Gone,
            FixtureDisposal::Deferred => DisposalStep::Deferred,
            FixtureDisposal::Remaining { until } => DisposalStep::Remaining { until },
        })
    }

    async fn collect_parked(&self, _: &DomainStorage, pool: &rtdb_log::PoolLog, db: Uuid) -> Result<()> {
        self.0.collect_parked(pool, db).await
    }

    async fn close_fork_edge(&self, _: &DomainStorage, parent: &rtdb_log::DatabaseLog, child: Uuid) -> Result<()> {
        self.0.close_fork_edge(parent, child).await
    }

    async fn audit(&self, _: &DomainStorage, db: Uuid) -> Result<()> {
        self.0.audit(db).await
    }

    async fn page_unfinished_drop(&self, _: &DomainStorage, db: Uuid, deadline: Option<rtdb_value::timestamp::Timestamp>) {
        self.0.page_unfinished_drop(db, deadline).await
    }

    async fn page_unread_suspension(&self, _: &DomainStorage, db: Uuid, end: u64, erase_by: rtdb_value::timestamp::Timestamp) {
        self.0.page_unread_suspension(db, end, erase_by).await
    }

    async fn collect(
        &self, storage: &DomainStorage, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        self.0.collect(log, head, storage.collection_clock()).await
    }

    async fn run_erasures(&self, _: &DomainStorage, issuer: Uuid) -> Result<()> {
        self.0.run_erasures(issuer).await
    }

    fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.0.followed_successors(store, units, db)
    }

    fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        self.0.successors_through(store, units, db, chain)
    }
}

/// Collects each database the test fixture names.
pub async fn collect_all(cell: &Cell) -> Collected {
    let mut collected = Collected::default();
    for db in [DATABASE, CHILD, SIBLING, OTHER] {
        let pass = Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(db)).await.unwrap();
        collected.deleted += pass.deleted;
        collected.pending += pass.pending;
        collected.bytes_held_unknown = collected.bytes_held_unknown.saturating_add(pass.bytes_held_unknown);
    }
    collected
}
