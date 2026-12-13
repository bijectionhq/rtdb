use rtdb_erasure::{ByReachability, Collected, ErasureOptions, ErasureStorage, ParkedFloorReader, Reclamation};
use rtdb_fold_persisted::{catalog::roots::FollowedSuccessors, catalog::Successors};
use rtdb_unit_store::unit_store::UnitStore;

use rtdb_writer::reclaim::DomainReclaim;

use std::{sync::{Arc, atomic::{AtomicI64, Ordering}}, time::Duration};

use logkeeper_contract::Lsn;
use rtdb_keys::StorageDomain;
use rtdb_fold_persisted::catalog::Limits;
use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock};
use rtdb_blob::{BlobStore as _, StorageRoot, memory::MemoryBlobStore, probe::Probe};
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::PlaintextTier};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use uuid::Uuid;

use rtdb_fold_persisted::durable_roots::ForkCut;
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, WriterCore};

use crate::test_support::cell_logs::CellLogs;

pub const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
pub const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);
pub const SIBLING: Uuid = Uuid::from_u128(0x623456789abcdef0123456789abcdef0);
pub const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);

const LIMITS: rtdb_log::CellLimits = rtdb_log::CellLimits::from_quiet_ms(100, 64 << 20, 1 << 20);

/// The directory's conditional store as a decorator of its provider leaf: its writes fail while `failing` is set, and it
/// counts the reads of masking marks and row-deadline suspensions.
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
        let (opened, _) = leaf.open_decorated(&StorageRoot::root(), |_| Arc::clone(&marks) as Arc<dyn rtdb_blob::BlobStore>)
            .expect("a memory leaf opens at its root");
        (marks, opened.registers)
    }

    fn write(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<()> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(rtdb_blob::error::Error::Remote { key: key.to_string(), message: "The directory is unavailable".into() });
        }
        Ok(())
    }

    fn observe(&self, key: &rtdb_blob::key::ObjectKey) {
        let register = key.as_str().strip_prefix(rtdb_blob::REGISTER_SPACE_PREFIX).and_then(|key| key.strip_prefix('/')).unwrap_or(key.as_str());
        if register.starts_with("masking-mark/") {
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
    async fn create(&self, key: &rtdb_blob::key::ObjectKey, bytes: bytes::Bytes) -> rtdb_blob::error::Result<rtdb_blob::CreateOutcome> {
        self.write(key)?;
        self.inner.create(key, bytes).await
    }
    async fn replace(&self, key: &rtdb_blob::key::ObjectKey, tag: &rtdb_blob::Tag, bytes: bytes::Bytes) -> rtdb_blob::error::Result<rtdb_blob::ReplaceOutcome> {
        self.write(key)?;
        self.inner.replace(key, tag, bytes).await
    }
    async fn delete_tagged(&self, key: &rtdb_blob::key::ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_blob::error::Result<bool> { self.inner.delete_tagged(key, tag).await }
    async fn read(&self, key: &rtdb_blob::key::ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &rtdb_blob::ReadContext) -> rtdb_blob::error::Result<bytes::Bytes> {
        self.inner.read(key, range, ctx).await
    }
    async fn head(&self, key: &rtdb_blob::key::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_blob::error::Result<rtdb_blob::BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &rtdb_blob::key::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_blob::error::Result<Option<(bytes::Bytes, rtdb_blob::Tag)>> {
        self.observe(key);
        self.inner.get_tagged(key, ctx).await
    }
    async fn list_page(
        &self, prefix: Option<&rtdb_blob::key::ObjectKey>, continuation: Option<&rtdb_blob::ListContinuation>, limit: usize, ctx: &rtdb_blob::ReadContext,
    ) -> rtdb_blob::error::Result<rtdb_blob::ListPage> {
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }
    async fn stage(&self, key: &rtdb_blob::key::ObjectKey, payload: rtdb_blob::StagePayload) -> rtdb_blob::error::Result<rtdb_blob::UploadToken> {
        self.write(key)?;
        self.inner.stage(key, payload).await
    }
    async fn complete(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::error::Result<rtdb_blob::CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::error::Result<()> { self.inner.abort(token).await }
    async fn completed(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::error::Result<Option<rtdb_blob::BlobMeta>> { self.inner.completed(token).await }
}

/// One cell: a head register, a domain store and key service, and a clock the test moves.
pub struct Cell {
    pub logs: CellLogs,
    /// The domain's objects as the cell's node reads and writes them, past no fault: [`Self::domain`].
    pub store: Arc<UnitStore>,
    /// The domain's units, opened at [`Self::leaf`] past no fault.
    pub domain: UnitStore,
    /// The provider leaf every space of the domain is stored in.
    pub leaf: Arc<MemoryBlobStore>,
    /// The fault the writers' storage reaches the leaf through ([`Probe::fail_next_write`]).
    pub faults: Arc<Probe>,
    /// What every path reaches the leaf with: the reads and listings the cell's node has issued.
    reads: Arc<Probe>,
    pub time: Arc<AtomicI64>,
    pub keyrings: Arc<UnitKeyrings>,
    pub storage: DatabaseOpener,
    pub incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
    /// The domain's job planning and building, over the storage's units.
    pub jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    pub marks: Arc<Marks>,
    /// The directory registers [`Self::marks`] decorates.
    marks_space: rtdb_blob::RegisterSpace,
    pub passes: ErasureStorage,
    /// The clock the cell's keyrings and masking marks are leased on.
    lease: Arc<ManualLeaseClock>,
}

/// The units a provider `leaf` holds, opened under `keyrings` and `tier` as another node would open them.
pub fn open_leaf(leaf: &Arc<MemoryBlobStore>, keyrings: Arc<UnitKeyrings>, tier: PlaintextTier) -> UnitStore {
    let (opened, _) = leaf.open_with_retirement(&StorageRoot::root()).expect("a memory leaf opens at its root");
    UnitStore::open_provider(opened, keyrings, tier).expect("a unit store opens over the leaf").0
}

/// Keyrings in memory, leased on `clock`.
fn leased_keyrings(clock: &Arc<ManualLeaseClock>) -> Arc<UnitKeyrings> {
    futures::executor::block_on(rtdb_keys::memory::memory_keyrings(clock.clone())).expect("a key home in memory opens")
}

impl Cell {
    /// How many reads of row units (`~objects/…`) have reached the cell's leaf.
    pub fn row_reads(&self) -> u64 {
        let rows = format!("{}/~objects", rtdb_unit_store::unit_name::FamilySpace::Unit.prefix());
        self.reads.reads_under(&rtdb_blob::key::ObjectKey::new(rows).expect("the row-unit family is a valid key"))
    }

    pub fn ledger_lists(&self) -> u64 {
        [DATABASE, CHILD].into_iter().map(|issuer| {
            let [entries, revocations, ..] = rtdb_fold_persisted::ledger::erase_ledger::prefixes(self.storage.domain_name(), issuer);
            let directory = |prefix: &str| rtdb_unit_store::unit_name::stored_key(&rtdb_blob::key::ObjectKey::new(prefix).unwrap())
                .expect("an erase-ledger prefix is a unit key");
            self.reads.lists_of(&directory(&entries)) + self.reads.lists_of(&directory(&revocations))
        }).sum()
    }

    /// The directory registers' space, reached through [`Self::marks`].
    pub fn marks_space(&self) -> rtdb_blob::RegisterSpace { self.marks_space.clone() }

    /// The cell's store as a node reads it: its units opened under their keyrings.
    pub fn units(&self) -> Arc<UnitStore> {
        Arc::clone(&self.store)
    }

    /// `key`'s bytes as the leaf holds them, a unit's sealed: read past every unit store, as a backup would copy them.
    pub async fn raw(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<bytes::Bytes> {
        let stored = rtdb_unit_store::unit_name::stored_key(key)?;
        self.leaf.read(&stored, None, &rtdb_blob::ReadContext::foreground()).await
    }

    /// Whether the leaf holds `key`, whatever its keyring entry says.
    pub async fn stored(&self, key: &rtdb_blob::key::ObjectKey) -> bool {
        self.raw(key).await.is_ok()
    }

    /// Writes `bytes` at `key` in the leaf, replacing what is there, past every unit store: a unit's bytes as given.
    pub async fn plant(&self, key: &rtdb_blob::key::ObjectKey, bytes: bytes::Bytes) {
        let stored = rtdb_unit_store::unit_name::stored_key(key).unwrap();
        if let rtdb_blob::CreateOutcome::Occupied = self.leaf.create(&stored, bytes.clone()).await.unwrap() {
            let current = self.leaf.head(&stored, &rtdb_blob::ReadContext::foreground()).await.unwrap();
            assert!(matches!(self.leaf.replace(&stored, &current.tag, bytes).await.unwrap(), rtdb_blob::ReplaceOutcome::Replaced(_)));
        }
    }

    /// Deletes `key` from the leaf past the domain's retirement, if it is there: an object lost under the cell's readers.
    pub async fn lose(&self, key: &rtdb_blob::key::ObjectKey) {
        let stored = rtdb_unit_store::unit_name::stored_key(key).unwrap();
        if let Ok(current) = self.leaf.head(&stored, &rtdb_blob::ReadContext::foreground()).await {
            assert!(self.leaf.delete_tagged(&stored, &current.tag).await.unwrap(), "{key} is lost");
        }
    }

    /// A leaf of its own holding `keys` as this cell's leaf holds them now: what a backup taken now would serve.
    pub async fn copy_of(&self, keys: &[rtdb_blob::key::ObjectKey]) -> Arc<MemoryBlobStore> {
        let copy = MemoryBlobStore::new("copy");
        for key in keys {
            let stored = rtdb_unit_store::unit_name::stored_key(key).unwrap();
            copy.create(&stored, self.raw(key).await.unwrap()).await.unwrap();
        }
        copy
    }

    pub fn new() -> Self {
        Self::with_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 })
    }

    pub fn with_limits(limits: Limits) -> Self {
        Self::with_fold_meta_limits(limits, rtdb_fold_persisted::meta::HeadLimits::default())
    }

    pub fn with_fold_meta_limits(limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(limits, fold_meta_limits, Arc::new(rtdb_keys::memory::FixedLineageSecret), leased_keyrings(&lease), lease)
    }

    /// A cell whose databases read their lineage secrets from `secrets`.
    pub fn with_lineage_secrets(secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(), secrets, leased_keyrings(&lease), lease)
    }

    /// A cell whose units are sealed under `keyrings`, leased on a clock of their own that [`Self::past_lease`] does not
    /// move.
    pub fn with_keyrings(keyrings: Arc<UnitKeyrings>) -> Self {
        Self::with_secrets(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_fold_persisted::meta::HeadLimits::default(), Arc::new(rtdb_keys::memory::FixedLineageSecret), keyrings, Arc::default())
    }

    /// Moves the lease clock on by `L_KEY`, past every masking mark and keyring the cell's node holds.
    pub fn past_lease(&self) {
        self.lease.advance(rtdb_unit_store::keyrings::L_KEY);
    }

    fn with_secrets(
        limits: Limits, fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits,
        lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>, keyrings: Arc<UnitKeyrings>, lease: Arc<ManualLeaseClock>,
    ) -> Self {
        let leaf = MemoryBlobStore::new("test");
        let (reads, faults) = (Probe::new(), Probe::new());
        let (opened, retirement) = leaf.open_decorated(&StorageRoot::root(), |blob| reads.decorate(blob))
            .expect("a memory leaf opens at its root");
        let objects = ObjectRetirement::new(Arc::new(retirement));
        let (domain_units, spaces) = UnitStore::open_provider(opened, Arc::clone(&keyrings), PlaintextTier::Off)
            .expect("a unit store opens over the leaf");
        let (faulted, _) = leaf.open_decorated(&StorageRoot::root(), |blob| faults.decorate(reads.decorate(blob)))
            .expect("a memory leaf opens at its root");
        let (faulty_units, _) = UnitStore::open_provider(faulted, Arc::clone(&keyrings), PlaintextTier::Off)
            .expect("a unit store opens over the leaf");
        let store: Arc<UnitStore> = Arc::new(domain_units.clone());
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
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::crypt::lineage::hold_fence::HOLD_LEASE,
        };
        let (marks, marks_space) = Marks::opened();
        let keys = Arc::new(LocalKeyService::default());
        let domain = StorageDomain::new("test").unwrap();
        let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let masking_marks = || rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks::new(
            rtdb_log::terminal_register::Registers::new(marks_space.clone()), domain.as_str().to_owned(), Arc::clone(keyrings.clock()),
        );
        let registers = rtdb_log::terminal_register::Registers::new(spaces.registers);
        let passes_opener = DatabaseOpener::new(OpenerParts {
            domain: domain.clone(),
            units: domain_units.clone(),
            keys: keys.clone(),
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached()),
            incidents: incidents.clone(),
            reclaim: Arc::new(DomainCollection {
                reach: ByReachability::without_retirement(), objects: objects.clone(), registers: registers.clone(),
            }),
            ports: PoolPorts {
                masking_marks: Some(masking_marks()), plane: Some(Arc::new(crate::ShardPlane::default())),
                head_extension: Some(&crate::PlacedHead),
                database_runtimes: rtdb_writer::runtime::DatabaseRuntimes::with_placed(Arc::new(crate::ShardRuntimeFactory::default())),
                frame_facts: Some(&rtdb_shard_proof::PlacedFrameFacts),
                record_facts: Some(&rtdb_shard_proof::PlacedRecordFacts), ..PoolPorts::default()
            },
        });
        let passes = erasure_storage(&passes_opener, registers, objects.clone());
        let storage = DatabaseOpener::new(OpenerParts {
            domain: domain.clone(),
            units: faulty_units,
            keys: keys.clone(),
            settings,
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached()),
            incidents: incidents.clone(),
            reclaim: Arc::new(FixtureCollection(passes.clone())),
            ports: PoolPorts {
                masking_marks: Some(masking_marks()),
                row_deadline_store: Some(rtdb_store::register::RegisterStore::in_memory()),
                head_extension: Some(&crate::PlacedHead),
                database_runtimes: rtdb_writer::runtime::DatabaseRuntimes::with_placed(Arc::new(crate::ShardRuntimeFactory::default())),
                frame_facts: Some(&rtdb_shard_proof::PlacedFrameFacts),
                record_facts: Some(&rtdb_shard_proof::PlacedRecordFacts),
                plane: Some(Arc::new(crate::ShardPlane::default())), ..PoolPorts::default()
            },
        });
        let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
            domain, storage.units().clone(), Arc::clone(storage.page_cache()), Arc::clone(&storage.settings().lineage_secrets),
            Arc::new(FixtureCollection(passes.clone())),
            rtdb_fold_persisted::derived::DerivedKinds::default().with_sections(Arc::new(rtdb_tx::typed::derive::TypedProjections)),
            Arc::clone(&storage.settings().memory),
            storage.settings().erase_ledger_bytes,
            Arc::clone(&storage.settings().monotonic), Arc::clone(&storage.settings().wall),
        ).with_head_codec(storage.head_codec()));
        let logs = CellLogs::new(storage.clone(), Arc::clone(&jobs), store.clone()).with_limits(LIMITS);
        // The keepers witness the cell's time, so timed and funded writes are decided where the test puts the clock.
        logs.set_time(time.load(Ordering::SeqCst));
        Self { logs, store, domain: domain_units, leaf, faults, reads, time, keyrings, storage, incidents, jobs, marks, marks_space, lease, passes }
    }

    /// Ends `db_id`'s log as a drop does: the witness its disposal takes.
    pub async fn end(&self, db_id: Uuid) -> rtdb_log::ended::LogEnded {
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
        use rtdb_fold_persisted::durable_roots::{object_at, put_birth_root};
        use rtdb_writer::{ChildBasis, PinnedRoot};
        use logkeeper_contract::RootBasis;

        let inherited = object_at(self.store.as_ref(), parent, Lsn(at)).await.unwrap();
        let window = rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW;
        let depth = inherited.depth().unwrap() + 1;
        let RootBasis::Checkpoint(checkpoint) = inherited.basis else { panic!("expected a fork checkpoint"); };
        let origin = ChildBasis { point: PinnedRoot { at, root, cap: Some(cap), window, depth }, parent: *checkpoint, exact: None, birth_time: Timestamp(self.time.load(Ordering::SeqCst)) };
        let mut database = self.storage.reader_state(parent).await.unwrap();
        let cold = database.forks().shared_birth(child, &origin, window, None).await.unwrap();
        put_birth_root(self.store.as_ref(), child, &cold, None).await.unwrap();
        self.logs.observer(child).adopt_fork(cold.root, cold.basis).await.unwrap();
    }

    /// Node `node`'s writer of `db_id`: it wakes `db_id`, or fails it over from the writer that holds it.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> WriterCore {
        self.logs.writer(db_id, node).await.unwrap()
    }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: rtdb_writer::SeatGrant) -> WriterCore {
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

/// The domain's passes over `opener`'s units, keeping its reclaim registers in `registers` and retiring objects through
/// `objects`.
fn erasure_evidence(evidence: &[rtdb_writer::reclaim::ShardEvidence]) -> Vec<rtdb_erasure::ShardCollectionEvidence> {
    evidence.iter().map(|proof| rtdb_erasure::ShardCollectionEvidence {
        shard: proof.shard, placement_epoch: proof.placement_epoch, collected_before: proof.collected_before,
    }).collect()
}

fn erasure_storage(opener: &DatabaseOpener, registers: rtdb_log::terminal_register::Registers, objects: ObjectRetirement) -> ErasureStorage {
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
            erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
        },
        rtdb_unit_store::crypt::lineage_secrets::KeyHomeLineageSecrets::new(
            Arc::clone(opener.store()), Arc::clone(opener.units().keys().lineages()),
        ),
        opener.units().clone(),
        registers,
        Arc::clone(opener.incidents()),
        Arc::new(WriterParkedFloor(opener.clone())),
        objects,
    ).with_frame_facts(opener.frame_facts()).with_head_codec(opener.head_codec())
}

/// The passes over whichever opener asks, as the cell's collection runs them.
struct DomainCollection {
    reach: ByReachability,
    objects: ObjectRetirement,
    registers: rtdb_log::terminal_register::Registers,
}

#[async_trait::async_trait]
impl DomainReclaim for DomainCollection {
    async fn collect(
        &self, opener: &DatabaseOpener, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        self.reach.collect(&erasure_storage(opener, self.registers.clone(), self.objects.clone()), log, head).await
    }

    async fn collect_with_shard_evidence(
        &self, opener: &DatabaseOpener, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>, evidence: &[rtdb_writer::reclaim::ShardEvidence],
    ) -> Result<()> {
        let storage = erasure_storage(opener, self.registers.clone(), self.objects.clone());
        self.reach.collect_with_shard_evidence(&storage, log, head, &erasure_evidence(evidence)).await
    }

    async fn run_erasures(&self, opener: &DatabaseOpener, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()> {
        self.reach.run_erasures(&erasure_storage(opener, self.registers.clone(), self.objects.clone()), time, issuer).await
    }

    async fn dispose_ended(
        &self, opener: &DatabaseOpener, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded,
    ) -> Result<rtdb_writer::reclaim::DisposalProgress> {
        let storage = erasure_storage(opener, self.registers.clone(), self.objects.clone());
        Ok(disposal_progress(self.reach.dispose(&storage, pool, ended).await?))
    }
}

fn disposal_progress(step: rtdb_erasure::DisposalStep) -> rtdb_writer::reclaim::DisposalProgress {
    match step {
        rtdb_erasure::DisposalStep::Gone => rtdb_writer::reclaim::DisposalProgress::Gone,
        rtdb_erasure::DisposalStep::Deferred | rtdb_erasure::DisposalStep::Remaining { .. } => rtdb_writer::reclaim::DisposalProgress::Pending,
    }
}

impl rtdb_maintenance::jobs::SuccessorSource for DomainCollection {
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.reach.followed_successors(store, units, db)
    }

    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        self.reach.successors_through(store, units, db, chain)
    }
}

/// The cell's passes, whichever opener asks: a writer's collection and erasures run over the unfaulted store, retiring
/// objects through the leaf's retirement.
struct FixtureCollection(ErasureStorage);

#[async_trait::async_trait]
impl DomainReclaim for FixtureCollection {
    async fn collect(
        &self, _: &DatabaseOpener, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        ByReachability::without_retirement().collect(&self.0, log, head).await
    }

    async fn collect_with_shard_evidence(
        &self, _: &DatabaseOpener, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>, evidence: &[rtdb_writer::reclaim::ShardEvidence],
    ) -> Result<()> {
        ByReachability::without_retirement().collect_with_shard_evidence(&self.0, log, head, &erasure_evidence(evidence)).await
    }

    async fn run_erasures(&self, _: &DatabaseOpener, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()> {
        ByReachability::without_retirement().run_erasures(&self.0, time, issuer).await
    }

    async fn dispose_ended(
        &self, _: &DatabaseOpener, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded,
    ) -> Result<rtdb_writer::reclaim::DisposalProgress> {
        Ok(disposal_progress(ByReachability::without_retirement().dispose(&self.0, pool, ended).await?))
    }
}

impl rtdb_maintenance::jobs::SuccessorSource for FixtureCollection {
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
        ByReachability::without_retirement().followed_successors(store, units, db)
    }

    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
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
