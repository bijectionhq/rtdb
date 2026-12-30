//! The erasure unit tests' cell: a head register, a domain store and key service, and a clock the test moves.

use std::{sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};

use bijection_effects::{Monotonic, Pause, Tick};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_catalog::Limits;
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock};
use rtdb_blob::{BlobStore as _, memory::MemoryBlobStore, probe::Probe};
use rtdb_unit_contract::StorageRoot;
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::{PlaintextTier, UnitStore}};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use uuid::Uuid;

use rtdb_fold_contract::domain_reclaim::DisposalProgress;
use rtdb_fold_contract::durable_roots::ForkCut;
use rtdb_fold_persisted::{catalog::roots::SuccessorSource, domain_reclaim::{DomainFloor, DomainReclaim, EndedDatabase}};
use rtdb_log::{DurableRoot, RtdbLog};
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, WriterHandle};
use rtdb_writer_retention::{parked_floor::ParkedFloor, standing::{Standings, memory::MemoryStandings}};

use super::cell_logs::{CellLogs, OBSERVER, cell_keepers};

impl CellLogs {
    pub async fn writer(&self, db: Uuid, node: u8) -> Result<WriterHandle> {
        self.open_core(self.opener(node), db, Some(rtdb_writer::SeatGrant::default()), |_| {}).await.map(WriterHandle::new)
    }

    pub async fn writer_with_grant(&self, db: Uuid, node: u8, grant: rtdb_writer::SeatGrant) -> Result<WriterHandle> {
        self.open_core(self.opener(node), db, Some(grant), |_| {}).await.map(WriterHandle::new)
    }

    pub(super) async fn park_for_end(&self, db: Uuid, node: u8) -> Result<()> {
        self.writer(db, node).await?.park_cold().await?;
        Ok(())
    }

    pub fn partitioned_log(&self) -> Arc<dyn RtdbLog> {
        Arc::new(rtdb_log::test_support::partitioned_log())
    }

    pub async fn reader(&self, db: Uuid) -> Result<WriterHandle> {
        self.opener(OBSERVER).latest_reader(db).await
    }
}

struct TestDueReporter;

impl rtdb_fold_contract::obligations::DueReporter for TestDueReporter {
    fn report<'a>(
        &'a self,
        _: Uuid,
        _: rtdb_history::attachment::due::ReportPosition,
        _: &'a rtdb_history::attachment::due::DueSet,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}

struct TestParkedFloor(ParkedFloor);

#[async_trait::async_trait]
impl rtdb_erasure::ParkedFloorReader for TestParkedFloor {
    async fn retention_floor(
        &self,
        _: &dyn RtdbLog,
        database: Uuid,
        root: &DurableRoot,
        witnessed: rtdb_domain::lapse::WitnessedLower,
    ) -> rtdb_value::error::Result<rtdb_fold_contract::restorable_floor::RestorableFloor> {
        self.0.retention_floor(database, root, witnessed).await
    }

    async fn retains_terminal_root(&self, _: uuid::Uuid, _: u64) -> rtdb_value::error::Result<bool> {
        Ok(false)
    }
}

/// The domain's passes over `floor`'s units, reading at most `erase_audit_pages` pages for one erase audit and retiring
/// objects through the leaf's retirement.
fn erasure_storage(floor: &ParkedFloor, collection: &TestCollection, erase_audit_pages: usize) -> rtdb_erasure::ErasureStorage {
    erasure_storage_at(floor, collection, erase_audit_pages, Arc::clone(floor.store()), floor.units().clone(), Arc::clone(floor.monotonic()))
}

fn erasure_storage_at(
    floor: &ParkedFloor, collection: &TestCollection, erase_audit_pages: usize, store: Arc<UnitStore>, units: UnitStore,
    monotonic: Arc<dyn Monotonic>,
) -> rtdb_erasure::ErasureStorage {
    rtdb_erasure::ErasureStorage::new(
        floor.domain(),
        store,
        Arc::clone(floor.keys()),
        rtdb_erasure::ErasureOptions {
            cache_bytes: floor.cache_bytes(),
            memory: Arc::clone(floor.memory()),
            buffer_bytes: floor.buffer_bytes(),
            monotonic,
            wall: Arc::clone(floor.wall()),
            disposal_pace: Duration::from_secs(60),
            lineage_secrets: Arc::clone(floor.lineage_secrets()),
            erase_audit_pages,
        },
        collection.families.clone(),
        units,
        collection.registers.clone(),
        Arc::clone(floor.incidents()),
        Arc::new(TestParkedFloor(floor.clone())),
        collection.objects.clone(),
        Arc::clone(&collection.standings),
    ).with_masking_marks(floor.masking_marks().cloned())
}

/// The domain's collection, which leaves the disposal of an ended database to the test.
pub(crate) struct TestCollection {
    domain: rtdb_erasure::DomainCollection,
    objects: ObjectRetirement,
    /// The domain's reclaim registers and fork staging.
    registers: rtdb_store::register::RegisterStore,
    families: rtdb_unit_store::birth_records::StorageKeys,
    standings: Arc<dyn Standings>,
}

impl TestCollection {
    /// The passes that `reach` runs over the domain of `parts`.
    pub(crate) fn new(reach: rtdb_erasure::ByReachability, parts: rtdb_erasure::CollectionParts) -> Self {
        let families = rtdb_unit_store::birth_records::StorageKeys::new(
            Arc::new(parts.units.clone()), Arc::clone(parts.units.keys().lineages().unwrap()),
        );
        let (objects, registers, standings) = (parts.objects.clone(), parts.registers.clone(), Arc::clone(&parts.standings));
        Self { domain: rtdb_erasure::DomainCollection::new(reach, parts).unwrap(), objects, registers, families, standings }
    }
}

#[async_trait::async_trait]
impl DomainReclaim for TestCollection {
    async fn admit_pending(&self, floor: &Arc<dyn DomainFloor>, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()> {
        self.domain.admit_pending(floor, db, through, digest).await
    }

    async fn collect(
        &self, floor: &Arc<dyn DomainFloor>, log: &Arc<dyn RtdbLog>, database: Uuid,
    ) -> Result<()> {
        self.domain.collect(floor, log, database).await
    }

    async fn run_erasures(&self, floor: &Arc<dyn DomainFloor>, time: &Arc<dyn RtdbLog>, issuer: Uuid) -> Result<()> {
        self.domain.run_erasures(floor, time, issuer).await
    }

    async fn owe_root(
        &self, floor: &Arc<dyn DomainFloor>, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>,
    ) -> Result<()> {
        self.domain.owe_root(floor, issuer, database, root, masked).await
    }

    async fn page_kept_suspension(
        &self, floor: &Arc<dyn DomainFloor>, time: &Arc<dyn RtdbLog>, database: Uuid, end: u64, erase_by: Timestamp,
    ) {
        self.domain.page_kept_suspension(floor, time, database, end, erase_by).await;
    }
    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> { None }
    fn erasure_behind(&self, _: Uuid) -> Arc<rtdb_catalog::ErasureBehind> { Arc::default() }
    async fn dispose_ended(
        &self, _: &Arc<dyn DomainFloor>, _: &Arc<dyn RtdbLog>, _: EndedDatabase,
    ) -> Result<DisposalProgress> {
        Ok(DisposalProgress::Pending)
    }
}

impl SuccessorSource for TestCollection {
    fn followed_successors(
        &self,
        store: std::sync::Arc<UnitStore>,
        units: rtdb_unit_store::unit_store::UnitStore,
        database: uuid::Uuid,
    ) -> std::sync::Arc<dyn rtdb_fold_persisted::catalog::roots::FollowedSuccessors> {
        self.domain.followed_successors(store, units, database)
    }

    fn successors_through(
        &self,
        store: std::sync::Arc<UnitStore>,
        units: rtdb_unit_store::unit_store::UnitStore,
        database: uuid::Uuid,
        chain: &[uuid::Uuid],
    ) -> std::sync::Arc<dyn rtdb_catalog::Successors> {
        self.domain.successors_through(store, units, database, chain)
    }
}


pub const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
pub const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);
pub const SIBLING: Uuid = Uuid::from_u128(0x623456789abcdef0123456789abcdef0);
pub const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);

/// The directory's conditional store as a decorator of its provider leaf: its writes fail while `failing` is set, and it
/// counts the reads of masking marks.
pub struct Marks {
    inner: Arc<dyn rtdb_blob::BlobStore>,
    pub failing: std::sync::atomic::AtomicBool,
    pub reads: std::sync::atomic::AtomicU64,
    pub suspension_reads: std::sync::atomic::AtomicU64,
}

impl Marks {
    /// The marks over a memory leaf of their own, and the register space that reaches the leaf through them.
    fn opened() -> (Arc<Self>, rtdb_blob::RegisterSpace) {
        let leaf = MemoryBlobStore::new("marks");
        let marks = Arc::new(Self {
            inner: leaf.clone(), failing: Default::default(), reads: Default::default(), suspension_reads: Default::default(),
        });
        let (opened, _) = leaf.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |_| Arc::clone(&marks) as Arc<dyn rtdb_blob::BlobStore>)
            .expect("a memory leaf opens at its root");
        (marks, opened.registers)
    }

    fn write(&self, key: &rtdb_unit_contract::key::ObjectKey) -> rtdb_unit_contract::error::Result<()> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(rtdb_unit_contract::error::Error::Remote { key: key.to_string(), message: "The directory is unavailable".into() });
        }
        Ok(())
    }

    fn observe(&self, key: &rtdb_unit_contract::key::ObjectKey) {
        let register = key.as_str().strip_prefix(rtdb_unit_contract::FamilySpace::Register.prefix()).and_then(|key| key.strip_prefix('/')).unwrap_or(key.as_str());
        if register.contains("/rtdb-erase-ledger/masking-mark/") {
            self.reads.fetch_add(1, Ordering::SeqCst);
        }
        if register.starts_with("suspension/") {
            self.suspension_reads.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[async_trait::async_trait]
impl rtdb_blob::BlobStore for Marks {
    fn namespace(&self) -> &rtdb_blob::NamespaceId { self.inner.namespace() }
    async fn create(&self, key: &rtdb_unit_contract::key::ObjectKey, bytes: bytes::Bytes) -> rtdb_unit_contract::error::Result<rtdb_blob::CreateOutcome> {
        self.write(key)?;
        self.inner.create(key, bytes).await
    }
    async fn replace(&self, key: &rtdb_unit_contract::key::ObjectKey, tag: &rtdb_blob::Tag, bytes: bytes::Bytes) -> rtdb_unit_contract::error::Result<rtdb_blob::ReplaceOutcome> {
        self.write(key)?;
        self.inner.replace(key, tag, bytes).await
    }
    async fn delete_tagged(&self, key: &rtdb_unit_contract::key::ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_unit_contract::error::Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
    async fn read(&self, key: &rtdb_unit_contract::key::ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &rtdb_blob::ReadContext) -> rtdb_unit_contract::error::Result<bytes::Bytes> {
        self.inner.read(key, range, ctx).await
    }
    async fn head(&self, key: &rtdb_unit_contract::key::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_unit_contract::error::Result<rtdb_blob::BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &rtdb_unit_contract::key::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_unit_contract::error::Result<Option<(bytes::Bytes, rtdb_blob::Tag)>> {
        self.observe(key);
        self.inner.get_tagged(key, ctx).await
    }
    async fn list_page(
        &self, prefix: Option<&rtdb_unit_contract::key::ObjectKey>, continuation: Option<&rtdb_blob::ListContinuation>, limit: usize, ctx: &rtdb_blob::ReadContext,
    ) -> rtdb_unit_contract::error::Result<rtdb_blob::ListPage> {
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }
    async fn stage(&self, key: &rtdb_unit_contract::key::ObjectKey, payload: rtdb_blob::StagePayload) -> rtdb_unit_contract::error::Result<rtdb_blob::UploadToken> {
        self.write(key)?;
        self.inner.stage(key, payload).await
    }
    async fn complete(&self, token: &rtdb_blob::UploadToken) -> rtdb_unit_contract::error::Result<rtdb_blob::CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &rtdb_blob::UploadToken) -> rtdb_unit_contract::error::Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &rtdb_blob::UploadToken) -> rtdb_unit_contract::error::Result<Option<rtdb_blob::BlobMeta>> { self.inner.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { true }
}

/// One cell: a head register, a domain store and key service, and a clock the test moves.
pub struct Cell {
    pub logs: CellLogs,
    /// The domain's objects as the cell's node reads and writes them: [`Self::domain`].
    pub store: Arc<UnitStore>,
    /// The domain's units, opened at [`Self::leaf`].
    pub domain: UnitStore,
    /// The provider leaf every space of the domain is stored in.
    pub leaf: Arc<MemoryBlobStore>,
    /// What the domain reaches the leaf with: the reads and listings the cell's node has issued.
    reads: Arc<Probe>,
    pub time: Arc<AtomicI64>,
    pub keyrings: Arc<UnitKeyrings>,
    pub storage: DatabaseOpener,
    pub incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
    /// The domain's job planning and building, over the storage's units.
    pub jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    collection: Arc<TestCollection>,
    pub marks: Arc<Marks>,
    /// The directory registers [`Self::marks`] decorates.
    marks_space: rtdb_blob::RegisterSpace,
    /// The clock the cell's keyrings and masking marks are leased on.
    pub lease: Arc<ManualLeaseClock>,
    /// What destroys the key series of a disposed database.
    pub key_retirement: rtdb_keys::KeyRetirement,
}

/// The system's monotonic clock, moved on by what the cell's time moved since `from`. A sleep lasts as long as it was asked to.
struct MovedClock {
    system: Arc<dyn Monotonic>,
    from: i64,
    time: Arc<AtomicI64>,
}

impl MovedClock {
    fn moved(&self) -> Duration {
        Duration::from_micros(u64::try_from(self.time.load(Ordering::SeqCst) - self.from).unwrap())
    }
}

impl Monotonic for MovedClock {
    fn now(&self) -> Tick { self.system.now().saturating_add(self.moved()) }

    fn through_suspend(&self) -> Option<Duration> { Some(self.system.through_suspend()? + self.moved()) }

    fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
        let left = deadline.into_std().saturating_duration_since(self.now().into_std());
        Box::pin(tokio::time::sleep(left))
    }

    fn yield_now(&self) -> Pause<'_> { self.system.yield_now() }

    fn cooperate(&self) -> Pause<'_> { self.system.cooperate() }
}

/// Lets `each` pass at the next create of an object whose stored key contains `key`, and at every one after it.
fn slow_next_create(reads: Arc<Probe>, logs: CellLogs, time: Arc<AtomicI64>, key: String, each: i64) {
    let again = Arc::clone(&reads);
    reads.before_next_create(&key.clone(), async move {
        let now = time.fetch_add(each, Ordering::SeqCst) + each;
        logs.set_keeper_interval(now, now);
        slow_next_create(again, logs, time, key, each);
    });
}

/// Keyrings in memory, leased on `clock`.
fn leased_keyrings(clock: &Arc<ManualLeaseClock>) -> Arc<UnitKeyrings> {
    rtdb_keys::memory::memory_keyrings(clock.clone()).expect("a key home in memory opens")
}

impl Cell {
    /// The domain's collection, disposal and erase passes, as the cell's node runs them.
    pub fn erasure(&self) -> rtdb_erasure::ErasureStorage {
        self.erasure_auditing(rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES)
    }

    /// [`Self::erasure`], reading at most `pages` pages for one erase audit.
    pub fn erasure_auditing(&self, pages: usize) -> rtdb_erasure::ErasureStorage {
        erasure_storage(&self.storage.parked_floor(), &self.collection, pages)
    }

    pub fn erasure_from_node(&self, keyrings: Arc<UnitKeyrings>) -> rtdb_erasure::ErasureStorage {
        let units = self.node(keyrings);
        erasure_storage_at(&self.storage.parked_floor(), &self.collection, rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES, Arc::new(units.clone()), units, Arc::clone(&self.storage.settings().monotonic))
    }

    /// Runs `act` just before the cell's next create of an object whose stored key contains `key`
    /// ([`Probe::before_next_create`]).
    pub fn before_next_create(&self, key: &str, act: impl Future<Output = ()> + Send + 'static) {
        self.reads.before_next_create(key, act);
    }

    /// The cell's passes over a store that takes `each` for every create of an object whose stored key contains `key`. The
    /// keepers, the wall and the clock of the passes all move on by it.
    pub fn slow_creates(&self, key: &str, each: Duration) -> rtdb_erasure::ErasureStorage {
        slow_next_create(Arc::clone(&self.reads), self.logs.clone(), Arc::clone(&self.time), key.to_owned(), i64::try_from(each.as_micros()).unwrap());
        let floor = self.storage.parked_floor();
        let monotonic = Arc::new(MovedClock {
            system: Arc::clone(floor.monotonic()), from: self.time.load(Ordering::SeqCst), time: Arc::clone(&self.time),
        });
        erasure_storage_at(&floor, &self.collection, rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES, Arc::clone(floor.store()), floor.units().clone(), monotonic)
    }

    /// Whether no such create has come yet.
    pub fn awaits_create(&self) -> bool { self.reads.awaits_create() }

    /// Fails the next upload of the unit `object` before a byte is stored, with no answer from the provider.
    pub fn lose_upload(&self, object: &rtdb_unit_contract::key::ObjectKey) {
        self.reads.fail_next_write(rtdb_unit_contract::unit_name::stored_key(object).unwrap().as_str());
    }

    /// Stores the next upload of the unit `object` and loses the provider's answer.
    pub fn lose_reply(&self, object: &rtdb_unit_contract::key::ObjectKey) {
        self.reads.lose_next_reply(rtdb_unit_contract::unit_name::stored_key(object).unwrap().as_str());
    }

    pub fn ledger_lists(&self) -> u64 {
        [DATABASE, CHILD].into_iter().map(|issuer| {
            let [entries, revocations, ..] = rtdb_erase_ledger::erase_ledger::prefixes(self.storage.domain_name(), issuer).unwrap();
            let directory = |prefix: &rtdb_unit_contract::scoped_path::ScopedObjectPath| rtdb_unit_contract::unit_name::stored_key(prefix.key())
                .expect("an erase-ledger prefix is a unit key");
            self.reads.lists_of(&directory(&entries)) + self.reads.lists_of(&directory(&revocations))
        }).sum()
    }

    /// The directory registers' space, reached through [`Self::marks`].
    pub fn marks_space(&self) -> rtdb_blob::RegisterSpace { self.marks_space.clone() }

    /// Refuse log trim with `StillNeeded` while `held` is true so published roots leave the open segment unretired.
    pub fn hold_log_trim(&self, held: bool) { self.logs.keepers().set_trim_held(held); }

    /// The cell's store as a node reads it: its units opened under their keyrings.
    pub fn units(&self) -> Arc<UnitStore> {
        Arc::clone(&self.store)
    }

    /// `key`'s bytes as the leaf holds them, a unit's sealed: read past every unit store, as a backup would copy them.
    pub async fn raw(&self, key: &rtdb_unit_contract::key::ObjectKey) -> rtdb_unit_contract::error::Result<bytes::Bytes> {
        let stored = rtdb_unit_contract::unit_name::stored_key(key)?;
        self.leaf.read(&stored, None, &rtdb_blob::ReadContext::foreground()).await
    }

    /// Whether the leaf holds `key`, whatever its keyring entry says.
    pub async fn stored(&self, key: &rtdb_unit_contract::key::ObjectKey) -> bool {
        self.raw(key).await.is_ok()
    }

    /// Writes `bytes` at `key` in the leaf, replacing what is there, past every unit store: a unit's bytes as given.
    pub async fn plant(&self, key: &rtdb_unit_contract::key::ObjectKey, bytes: bytes::Bytes) {
        let stored = rtdb_unit_contract::unit_name::stored_key(key).unwrap();
        if let rtdb_blob::CreateOutcome::Occupied = self.leaf.create(&stored, bytes.clone()).await.unwrap() {
            let current = self.leaf.head(&stored, &rtdb_blob::ReadContext::foreground()).await.unwrap();
            assert!(matches!(self.leaf.replace(&stored, &current.tag, bytes).await.unwrap(), rtdb_blob::ReplaceOutcome::Replaced(_)));
        }
    }

    /// Deletes `key` from the leaf past the domain's retirement, if it is there: an object lost under the cell's readers.
    pub async fn lose(&self, key: &rtdb_unit_contract::key::ObjectKey) {
        let stored = rtdb_unit_contract::unit_name::stored_key(key).unwrap();
        if let Ok(current) = self.leaf.head(&stored, &rtdb_blob::ReadContext::foreground()).await {
            assert!(self.leaf.delete_tagged(&stored, &current.tag).await.unwrap().is_deleted(), "{key} is lost");
        }
    }

    /// A leaf of its own holding `keys` as this cell's leaf holds them now: what a backup taken now would serve.
    pub async fn copy_of(&self, keys: &[rtdb_unit_contract::key::ObjectKey]) -> Arc<MemoryBlobStore> {
        let copy = MemoryBlobStore::new("copy");
        for key in keys {
            let stored = rtdb_unit_contract::unit_name::stored_key(key).unwrap();
            copy.create(&stored, self.raw(key).await.unwrap()).await.unwrap();
        }
        copy
    }

    /// The domain's units as another node opens them: over the same leaf, under `keyrings`.
    pub fn node(&self, keyrings: Arc<UnitKeyrings>) -> UnitStore {
        open_leaf(&self.leaf, keyrings)
    }

    pub fn new() -> Self {
        Self::with_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 })
    }

    pub fn with_limits(limits: Limits) -> Self {
        Self::with_fold_meta_limits(limits, rtdb_fold_persisted::meta::HeadLimits::default())
    }

    pub fn with_fold_meta_limits(limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(limits, fold_meta_limits, Arc::new(rtdb_keys::memory::FixedLineageSecret), leased_keyrings(&lease), lease, 64 << 20)
    }

    /// A cell whose node has `memory` bytes.
    pub fn with_memory(memory: usize) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(), Arc::new(rtdb_keys::memory::FixedLineageSecret), leased_keyrings(&lease), lease, memory)
    }

    /// A cell whose databases read their lineage secrets from `secrets`.
    pub fn with_lineage_secrets(secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(), secrets, leased_keyrings(&lease), lease, 64 << 20)
    }

    /// A cell whose units are sealed under `keyrings`, leased on a clock of their own that [`Self::past_lease`] does not
    /// move.
    pub fn with_keyrings(keyrings: Arc<UnitKeyrings>) -> Self {
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(), Arc::new(rtdb_keys::memory::FixedLineageSecret), keyrings, Arc::default(), 64 << 20)
    }

    /// A cell whose serving store and erasure passes ship recovery copies to `copies`.
    pub fn with_recovery_region(copies: impl rtdb_unit_store::unit_store::RecoveryCopies + 'static) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets_inner(
            Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(),
            Arc::new(rtdb_keys::memory::FixedLineageSecret),
            leased_keyrings(&lease),
            lease,
            64 << 20,
            move |units| units.with_recovery_history(copies),
        )
    }

    /// A builder of the domain's jobs with `memory` bytes of its own, as a worker has.
    pub fn jobs_within(&self, memory: usize) -> rtdb_maintenance::jobs::DomainJobs {
        Self::domain_jobs(&self.storage, self.domain.clone(), self.collection.clone(), rtdb_budget::memory::MemoryBudget::new(memory))
    }

    fn domain_jobs(
        storage: &DatabaseOpener, units: UnitStore, collection: Arc<TestCollection>, memory: Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> rtdb_maintenance::jobs::DomainJobs {
        let settings = storage.settings();
        rtdb_maintenance::jobs::DomainJobs::new(
            rtdb_maintenance::MergeConfig::new(std::env::temp_dir()),
            storage.domain(), units, Arc::clone(storage.page_cache()), Arc::clone(&settings.lineage_secrets), collection,
            Default::default(), memory, Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(settings.erase_inflight), storage.masking_marks().cloned(),
        )
    }

    /// Moves the lease clock on by `L_KEY`, past every masking mark and keyring the cell's node holds.
    pub fn past_lease(&self) {
        self.lease.advance(rtdb_keys::keyrings::L_KEY);
    }

    fn with_secrets(
        limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits,
        lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>, keyrings: Arc<UnitKeyrings>, lease: Arc<ManualLeaseClock>,
        memory: usize,
    ) -> Self {
        Self::with_secrets_inner(limits, fold_meta_limits, lineage_secrets, keyrings, lease, memory, |units| units)
    }

    fn with_secrets_inner(
        limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits,
        lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>, keyrings: Arc<UnitKeyrings>, lease: Arc<ManualLeaseClock>,
        memory: usize, configure_units: impl FnOnce(UnitStore) -> UnitStore,
    ) -> Self {
        let leaf = MemoryBlobStore::new("test");
        let reads = Probe::new();
        let (opened, retirement) = leaf.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |blob| reads.decorate(blob))
            .expect("a memory leaf opens at its root");
        let objects = ObjectRetirement::new(Arc::new(retirement));
        let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(&keyrings), PlaintextTier::Off)
            .expect("a unit store opens over the leaf");
        let units = configure_units(units);
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let time = Arc::new(AtomicI64::new(10));
        let memory = rtdb_budget::memory::MemoryBudget::new(memory);
        let settings = DatabaseSettings {
            log_quota_bytes: None,
            staging_stock_bytes: 64 << 20,
            monotonic: rtdb_effects::system::monotonic(),
            wall: rtdb_effects::manual::SharedWall::over(Arc::clone(&time)),
            limits,
            fold_meta_limits,
            flush_max_age: Duration::ZERO,
            cache_bytes: 1 << 20,
            memory,
            buffer_bytes: 1 << 20,
            lineage_secrets,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::lineage::fork_fence::FENCE_LEASE,
        };
        let (marks, marks_space) = Marks::opened();
        let keys = Arc::new(LocalKeyService::new(rtdb_effects::system::entropy()));
        // Each is another handle on the same keys.
        let key_retirement = || LocalKeyService::clone(&keys).with_retirement().1;
        let domain = StorageDomain::new("test").unwrap();
        let masking_marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            rtdb_store::register::RegisterStore::new(marks_space.clone()), domain.as_str().to_owned(), Arc::clone(keyrings.clock()),
        );
        let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let keepers = cell_keepers();
        keepers.set_interval(time.load(Ordering::SeqCst), time.load(Ordering::SeqCst));
        let standings = Arc::new(MemoryStandings::default());
        let place = rtdb_writer::opener::PoolPlace {
            cell: rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap(),
            pool: rtdb_domain::placement::PoolId::new("test".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
        };
        let collection = Arc::new(TestCollection::new(rtdb_erasure::ByReachability::new(key_retirement()), rtdb_erasure::CollectionParts {
            cell: rtdb_store::register::Cell::new("cell"),
            domain: domain.clone(),
            units: units.clone(),
            keys: keys.clone(),
            options: rtdb_erasure::ErasureOptions::new(
                settings.pass_resources(), Duration::from_secs(60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
            ),
            registers: rtdb_store::register::RegisterStore::new(spaces.registers),
            incidents: incidents.clone(),
            terminals: None,
            objects,
            standings: Arc::clone(&standings) as Arc<dyn Standings>,
        }));
        let storage = DatabaseOpener::new(OpenerParts {
            log: keepers.log(0),
            place,
            standings: Arc::clone(&standings) as Arc<dyn Standings>,
            interpreters: rtdb_writer::OpenerInterpreters::aligned(),
            domain,
            units: units.clone(),
            keys: keys.clone(),
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::default()),
            incidents: incidents.clone(),
            reclaim: collection.clone(),
            ports: PoolPorts {
                due_reporter: Some(Arc::new(TestDueReporter)),
                masking_marks: Some(masking_marks),
                ..PoolPorts::isolated()
            },
        }).expect("fresh root cache");
        let jobs = Arc::new(Self::domain_jobs(&storage, units.clone(), collection.clone(), Arc::clone(&settings.memory)));
        let logs = CellLogs::new(keepers, storage.clone(), Arc::clone(&jobs), store.clone(), standings);
        // The keepers witness the cell's time, so timed and funded writes are decided where the test puts the clock.
        logs.set_time(time.load(Ordering::SeqCst));
        Self { logs, store, domain: units, leaf, reads, time, keyrings, storage, incidents, jobs, collection, marks, marks_space, lease, key_retirement: key_retirement() }
    }

    /// Ends `db_id`'s log as a drop does: the witness its disposal takes.
    pub async fn end(&self, db_id: Uuid) -> EndedDatabase {
        self.logs.end(db_id).await.unwrap()
    }

    /// Creates `db_id` born parked on the empty root.
    pub async fn create(&self, db_id: Uuid) {
        self.logs.create(db_id).await.unwrap();
    }

    /// Creates `CHILD` parked on a fork of `parent`'s root published through `at` with top-page digest `root`.
    pub async fn child(&self, parent: Uuid, at: u64, root: [u8; 32]) {
        self.child_for(CHILD, parent, at, root).await;
    }

    /// Creates `CHILD` as `parent`'s declared-loss successor, on its root published through `at`.
    pub async fn loss_successor(&self, parent: Uuid, at: u64, root: [u8; 32]) {
        self.logs.bear_fork(CHILD, parent, at, root, ForkCut::DeclaredLoss { lost: parent, inherited: None }, rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW).await.unwrap();
    }

    pub async fn child_for(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32]) {
        self.logs.bear_fork(child, parent, at, root, ForkCut::Head, rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW).await.unwrap();
    }

    /// Node `node`'s writer of `db_id`: it wakes `db_id`, or fails it over from the writer that holds it.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> WriterHandle {
        loop {
            match self.logs.writer(db_id, node).await {
                Ok(handle) => return handle,
                Err(error) if error.code == rtdb_writer::errors::FAMILY_ERASE_UNRESOLVED
                    && error.message.as_deref().is_some_and(|m| m.contains(rtdb_tx::errors::ERASE_STAMP_PENDING.name)) =>
                {
                    self.advance_by(1);
                }
                Err(error) => panic!("opening writer for {db_id} failed: {error:?}"),
            }
        }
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

    pub fn observer_log(&self) -> Arc<dyn rtdb_log::RtdbLog> {
        self.logs.observer_log()
    }

    pub fn partitioned_log(&self) -> Arc<dyn rtdb_log::RtdbLog> {
        self.logs.partitioned_log()
    }

    /// Sets the keepers' clocks so their verified witnessed interval is `[lower, upper]`.
    pub fn set_keeper_interval(&self, lower: i64, upper: i64) {
        self.logs.set_keeper_interval(lower, upper);
    }

    pub fn advance_by(&self, micros: i64) {
        self.at(self.time.load(Ordering::SeqCst) + micros);
    }

    /// Lets time pass until `micros`. A write may have let more pass already ([`Self::erase`]), and time never runs back.
    pub fn at(&self, micros: i64) {
        let micros = micros.max(self.time.fetch_max(micros, Ordering::SeqCst));
        self.logs.set_keeper_interval(micros, micros);
    }

    /// Commits `request`, which erases, as a client does. An erase is stamped at what the keepers have witnessed, so one
    /// that follows a write in the same instant is refused until that write lies in the past: this waits as long as the
    /// refusal says and sends the same request again. A test about that wait sends its erase itself.
    pub async fn erase(&self, writer: &WriterHandle, request: rtdb_tx::transact::GuardedWrite) -> Result<rtdb_tx_contract::receipt::Receipt> {
        loop {
            match writer.transact(request.clone()).await {
                Err(pending) if pending.code == rtdb_tx::errors::ERASE_STAMP_PENDING => self.wait_out(&pending),
                answered => return answered,
            }
        }
    }

    /// Lets the time pass for which `pending`, the refusal of an erase, says its stamp is pending.
    pub fn wait_out(&self, pending: &Anomaly) {
        let wait = pending.retry_after().expect("a pending stamp names how long it is pending");
        self.advance_by(i64::try_from(wait.as_micros()).unwrap().max(1));
    }
}

/// The units a provider `leaf` holds, opened under `keyrings` as another node would open them.
pub fn open_leaf(leaf: &Arc<MemoryBlobStore>, keyrings: Arc<UnitKeyrings>) -> UnitStore {
    let (opened, _) = leaf.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).expect("a memory leaf opens at its root");
    UnitStore::open_provider(&std::env::temp_dir(), opened, keyrings, PlaintextTier::Off).expect("a unit store opens over the leaf").0
}

/// Collects each database the test fixture names.
pub async fn collect_all(cell: &Cell) -> rtdb_erasure::Collected {
    let mut collected = rtdb_erasure::Collected::default();
    let storage = cell.erasure();
    for db in [DATABASE, CHILD, SIBLING, OTHER] {
        let pass = rtdb_erasure::Reclamation::over(&storage, cell.observer_log()).with_retirement(&cell.key_retirement).collect_db(db).await.unwrap();
        collected.deleted += pass.deleted;
        collected.pending += pass.pending;
    }
    collected
}
