//! The cell's test fixture: shared memory logs with fault/CAS hooks, an in-memory domain storage
//! fixture, and a node built over `LifecycleActs`, `Seats`, `NodeHeads`, `PoolHeads`, and `DueRunner`.

pub(crate) use std::collections::{HashMap, VecDeque};
pub(crate) use std::sync::{Arc, OnceLock};
use std::sync::atomic::{AtomicUsize, Ordering};
pub(crate) use std::time::Duration;

pub(crate) use async_trait::async_trait;
pub(crate) use bytes::Bytes;
pub(crate) use logkeeper_contract::{
    BatchSeal, BoxFuture, CellId, Checkpoint, CheckpointEvidence, Clock, DbRef,
    FenceCertificate, FetchedRoot, Fresh, Head, HeadReads, HeadVersion, Heads, EvidenceVerifier,
    KeyDigest, Lsn, Maintenance, Member, Next, NodeId as LogNode, AcceptedPage, PoolId, Query, ReadResult,
    Refusal, RootBasis, RootFetch, Scope, Sealed, SegmentId, SegmentReads, SegmentRef, Versioned,
    Witnessed, WriteError, WriteResult, Writer as LogWriter,
};
pub(crate) use logkeeper_testkit::{LogCall, MemoryLog, MemoryLogWorld};
pub(crate) use parking_lot::Mutex;
pub(crate) use rtdb_budget::memory::MemoryBudget;
pub(crate) use rtdb_cell::PoolLogs;
pub(crate) use rtdb_cell::databases::WriterDatabases;
pub(crate) use {rtdb_cell::decide::LossEvidence, rtdb_cell_membership::outcome::Outcome};
pub(crate) use {rtdb_cell_due::due_runner::{CellDueReporter, DueRunner, DueRunnerConfig, DueRunnerParts, ShardOwnership}, rtdb_cell::node_dues::{NodeDueExecutor, NodeDueParts, NodePoolDueWork, RegisterDisposal}};

/// The fixture node owns every due-queue shard of its pool.
pub struct EveryShard;

impl ShardOwnership for EveryShard {
    fn owns(&self, _rank_key: &str, _now: rtdb_store::register::Millis) -> bool { true }
}

/// The fixture runs no control process, so a register disposal it asks for stays unanswered and backs off.
pub struct NoControlProcess;

#[async_trait::async_trait]
impl RegisterDisposal for NoControlProcess {
    async fn dispose(&self, claimed: &rtdb_cell_due::due_queue::DueMarker) -> rtdb_value::error::Result<rtdb_cell_due::due_runner::Disposal> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_records::errors::REGISTER_DISPOSAL_UNAVAILABLE,
            format!("No control process answers {} in this fixture", claimed.key())))
    }
}
pub(crate) use rtdb_cell::lifecycle::acts::{Created, LifecycleActs};
pub(crate) use rtdb_cell::lifecycle::desk::IdClaim;
pub(crate) use rtdb_cell::lifecycle::node_heads::NodeHeads;
pub(crate) use rtdb_cell::lifecycle::pool_heads::PoolHeads;
pub(crate) use rtdb_cell::lifecycle::seats::{Seats, SeatsParts};
use rtdb_cell::seat::SeatKind;
pub(crate) use rtdb_cell_records::name::DatabaseName;
pub(crate) use rtdb_history::lineage::LineagePolicy;
pub(crate) use rtdb_cell_records::records::{LifecycleOutcome, MemberRecord, MemberRole};
pub(crate) use rtdb_cell_due::due_store::DueStore;
pub(crate) use rtdb_cell::residency::Residency;
pub(crate) use rtdb_erasure::ByReachability;
pub(crate) use rtdb_catalog::Limits;
pub(crate) use rtdb_value::census::CensusRegister;
pub(crate) use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock};
pub(crate) use rtdb_log::{DatabaseLog, PoolLog};
pub(crate) use rtdb_store::register::{Cell, Db, NodeId, Pool};
pub(crate) use rtdb_keys::StorageDomain;
pub(crate) use rtdb_value::coord::DatabaseId;
pub(crate) use rtdb_value::error::{Anomaly, Result};
pub(crate) use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, WriterHandle};
const CREATE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.testkit/create", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const TEST: rtdb_value::error::Code = rtdb_value::error::Code::new("test", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));

pub(crate) fn pool_id(pool: &Pool) -> Result<PoolId> {
    rtdb_cell_records::pool_name::data_pool(pool.as_str())?;
    logkeeper_contract::PoolName::new(pool.as_str()).map(|name| PoolId::new(logkeeper_testkit::test_domain(), name))
        .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::POOL, format!("{pool} is not a pool name")))
}

pub fn key(n: u8) -> KeyDigest {
    [n; 32]
}

// -------------------------------------------------------------------------------------------------
// Storage fixture & root fetch

/// The root objects tests install directly via `Hooked`, falling back to `DatabaseOpener::parent_roots`
/// once a `Node` has opened the fixture's storage domain.
#[derive(Default)]
struct FakeRoots {
    installed: Mutex<HashMap<logkeeper_contract::RootReference, FetchedRoot>>,
    parent: OnceLock<Arc<dyn RootFetch>>,
}

impl FakeRoots {
    fn put(&self, root: FetchedRoot) {
        if let Some(reference) = root.reference() {
            self.installed.lock().insert(reference, root);
        }
    }

    fn head(&self, db: DbRef, head: &Head) {
        match head {
            Head::Cold(logkeeper_contract::ColdImage {
                cut: logkeeper_contract::Cut { through, chain, .. },
                root,
                basis,
            })
            | Head::End { root: Some(root), end: through, chain, basis, .. } => {
                self.put(FetchedRoot {
                    bytes: root.clone(),
                    db,
                    through: *through,
                    chain: *chain,
                    basis: basis.clone(),
                });
            }
            _ => {}
        }
    }
}

impl RootFetch for FakeRoots {
    fn fetch_root<'a>(
        &'a self, reference: &'a logkeeper_contract::RootReference,
    ) -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::RootLookup> {
        use logkeeper_contract::RootLookup;
        Box::pin(async move {
            if let Some(root) = self.installed.lock().get(reference).cloned() {
                return RootLookup::Found(root);
            }
            match self.parent.get() {
                Some(parent) => parent.fetch_root(reference).await,
                None => RootLookup::Absent,
            }
        })
    }
}

/// Shared root fetch, and a lazily opened storage domain at a memory provider leaf, for cell tests.
#[derive(Default)]
pub struct FakeStorage {
    roots: Arc<FakeRoots>,
    marks: OnceLock<rtdb_log::terminal_register::Registers>,
    incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
    domain: OnceLock<Arc<TestDatabases>>,
}

impl FakeStorage {
    /// The storage domain's unit store, where a family's legal-hold slot lives (§2.10-H.19.0).
    pub fn unit_store(&self) -> Arc<rtdb_unit_store::unit_store::UnitStore> {
        Arc::clone(self.databases().opener.store())
    }

    fn marks(&self) -> &rtdb_log::terminal_register::Registers {
        self.marks.get_or_init(rtdb_log::terminal_register::Registers::in_memory)
    }

    /// Marks an erase of `db` at `at` that its ledger does not hold, as if the entry had been lost.
    pub async fn lose_erase_entry(&self, db: Db, at: u64) {
        let marks = rtdb_erase_ledger::masking_mark::MaskingMarkRegisters::new(self.marks().objects());
        marks.open_masking_mark("test", db).await.unwrap();
        marks.advance_masking_mark("test", db, at, None, 1).await.unwrap();
    }

    /// The incidents that the domain's databases recorded since the last call.
    pub fn incidents(&self) -> Vec<rtdb_observe::Incident> { self.incidents.take() }

    /// The domain's passes, as the node's due work builds them.
    pub fn erasure(&self) -> rtdb_erasure::ErasureStorage {
        let databases = self.databases();
        databases.collection.erasure(&databases.opener)
    }

    /// The storage domain's databases: an opener and collection over a [`MemoryBlobStore`] leaf opened through
    /// [`UnitStore::open_provider`], opened at the first call.
    fn databases(&self) -> Arc<TestDatabases> {
        Arc::clone(self.domain.get_or_init(|| {
            let memory = MemoryBudget::new(64 << 20);
            let effects = rtdb_effects::system::effects();
            let settings = DatabaseSettings {
                staging_stock_bytes: 64 << 20,
                monotonic: Arc::clone(effects.monotonic()),
                wall: Arc::clone(effects.wall()),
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
                hold_lease: rtdb_lineage::lineage::fork_fence::FENCE_LEASE,
            };
            let lease = Arc::new(ManualLeaseClock::default());
            let keyrings = rtdb_keys::memory::memory_keyrings(lease)
                .expect("in-memory keyrings open");
            let (opened, retirement) = rtdb_blob::memory::MemoryBlobStore::new("test")
                .open_with_retirement(&rtdb_blob::StorageRoot::root())
                .expect("a memory leaf opens at its root");
            let (units, spaces) = rtdb_unit_store::unit_store::UnitStore::open_provider(
                opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off,
            )
            .expect("a unit store opens over the leaf");
            let (keys, key_retirement) =
                LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
            let domain = StorageDomain::new("test").unwrap();
            let incidents: Arc<dyn rtdb_observe::IncidentSink> = self.incidents.clone();
            let collection = Arc::new(rtdb_collection::DomainCollection::new(
                ByReachability::new(key_retirement),
                rtdb_collection::CollectionParts {
                    domain: domain.clone(),
                    units: units.clone(),
                    keys: keys.clone(),
                    options: rtdb_collection::erasure_options(
                        &settings,
                        Duration::from_secs(5 * 60),
                        rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
                    ),
                    registers: rtdb_log::terminal_register::Registers::new(spaces.registers),
                    incidents: Arc::clone(&incidents),
                    terminals: None,
                    objects: rtdb_unit_store::retirement::ObjectRetirement::new(Arc::new(retirement)),
                },
            ));
            let masking_marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
                self.marks().clone(),
                domain.as_str().to_owned(),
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
                domain,
                units,
                Arc::clone(opener.page_cache()),
                Arc::clone(&settings.lineage_secrets),
                collection.clone(),
                rtdb_fold_persisted::derived_kinds::DerivedKinds::default(),
                memory,
                Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), opener.masking_marks().cloned(),
            ));
            let _ = self.roots.parent.set(opener.parent_roots());
            Arc::new(TestDatabases { opener, collection, jobs })
        }))
    }
}

struct TestDatabases {
    opener: DatabaseOpener,
    collection: Arc<rtdb_collection::DomainCollection>,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
}

#[async_trait]
impl WriterDatabases for TestDatabases {
    async fn writer_database(&self, db_id: DatabaseId) -> Result<WriterHandle> {
        self.opener.writer_database(db_id.uuid()).await
    }

    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle> {
        self.opener.reader_database(db_id.uuid()).await
    }

    fn opener(&self) -> &DatabaseOpener {
        &self.opener
    }

    fn collection(&self) -> &rtdb_collection::DomainCollection {
        &self.collection
    }

    fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> {
        &self.jobs
    }

    fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> {
        None
    }
}


// -------------------------------------------------------------------------------------------------
// Logs

/// What a [`Hooked`] log does to each head it reads back.
type Forge = Arc<dyn Fn(Head) -> Head + Send + Sync>;

/// What a [`Hooked`] log runs before or after its next seal/head read.
type LogHook = Box<dyn FnOnce() -> BoxFuture<'static, ()> + Send>;

/// How long the test register's keepers wait on a silent writer.
const QUIET: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Hooks {
    before_seal: Mutex<Option<LogHook>>,
    after_seal: Mutex<Option<LogHook>>,
    after_head: Mutex<Option<LogHook>>,
    forge: Mutex<Option<Forge>>,
    faults: Mutex<HashMap<LogCall, VecDeque<WriteError>>>,
}

impl Hooks {
    fn fault(&self, call: LogCall) -> Option<WriteError> {
        self.faults.lock().get_mut(&call)?.pop_front()
    }

    fn refusal(&self, call: LogCall) -> Option<Refusal> {
        self.fault(call).map(|error| match error {
            WriteError::Definite(refusal) => refusal,
            WriteError::Unknown(_) => Refusal::Unreachable,
        })
    }
}

/// One cell's head register and keepers, as Logkeeper's reference log keeps them.
#[derive(Clone)]
pub struct SharedLog(Arc<std::sync::Mutex<MemoryLogWorld>>);

impl Default for SharedLog {
    fn default() -> Self {
        Self(MemoryLog::world(QUIET))
    }
}

impl SharedLog {
    pub fn world(&self) -> std::sync::MutexGuard<'_, MemoryLogWorld> {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn verifier(&self) -> Arc<dyn EvidenceVerifier> {
        self.world().identities()
    }

    pub fn as_writer(&self, me: KeyDigest) -> TestLog {
        TestLog { world: self.clone(), me, hooks: Arc::default() }
    }

    pub fn handle(&self, me: KeyDigest, pool: &Pool) -> MemoryLog {
        MemoryLog::handle(
            &self.0,
            me,
            LogNode(u128::from(me[0])),
            test_cell(),
            pool_id(pool).expect("pool"),
            Arc::new(logkeeper_contract::NoRoots),
        )
    }

    pub fn silence(&self, writer: KeyDigest) { self.world().silence(writer) }
    pub fn lose_quorum(&self, segment: SegmentId) { self.world().lose_quorum(segment) }
    pub fn lose_member(&self, segment: SegmentId) { self.world().lose_member(segment) }
    pub fn expire(&self, segment: SegmentId) { self.world().expire(segment) }
    pub fn set_time(&self, micros: i64) { self.world().set_time(micros) }
    pub fn short_fence(&self, segment: SegmentId, replies: usize) { self.world().short_fence(segment, replies) }
    pub fn accept_on_minority(&self, segment: SegmentId, record: logkeeper_contract::Record) {
        self.world().accept_on_minority(segment, record)
    }
    pub fn holds_key(&self, segment: SegmentId) -> bool { self.world().holds_key(segment) }
    pub fn skew(&self, keeper: logkeeper_contract::KeeperId, micros: i64) { self.world().skew(keeper, micros) }

}

fn test_cell() -> CellId {
    CellId::new("c").expect("a cell name")
}

/// A node's log before [`node`] binds it to a pool: its world, its key, and its hooks.
#[derive(Clone)]
pub struct TestLog {
    world: SharedLog,
    me: KeyDigest,
    hooks: Arc<Hooks>,
}

impl TestLog {
    pub fn before_seal(&self, hook: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) {
        *self.hooks.before_seal.lock() = Some(Box::new(hook));
    }

    pub fn after_seal(&self, hook: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) {
        *self.hooks.after_seal.lock() = Some(Box::new(hook));
    }

    pub fn after_head(&self, hook: impl FnOnce() -> BoxFuture<'static, ()> + Send + 'static) {
        *self.hooks.after_head.lock() = Some(Box::new(hook));
    }

    pub fn forge(&self, forge: impl Fn(Head) -> Head + Send + Sync + 'static) {
        *self.hooks.forge.lock() = Some(Arc::new(forge));
    }

    pub fn inject(&self, call: LogCall, error: WriteError) {
        self.hooks.faults.lock().entry(call).or_default().push_back(error);
    }

    pub fn pool_log(&self, pool: &Pool, storage: &FakeStorage) -> PoolLog {
        self.bind(pool, &storage.roots).0
    }

    fn bind(&self, pool: &Pool, roots: &Arc<FakeRoots>) -> (PoolLog, Arc<MemoryLog>) {
        let scope = Scope { cell: test_cell(), pool: pool_id(pool).expect("pool") };
        let handle = Arc::new(MemoryLog::handle(
            &self.world.0,
            self.me,
            LogNode(u128::from(self.me[0])),
            scope.cell.clone(),
            scope.pool.clone(),
            Arc::clone(roots) as Arc<dyn RootFetch>,
        ));
        let hooked = Hooked {
            inner: Arc::clone(&handle),
            hooks: Arc::clone(&self.hooks),
            roots: Arc::clone(roots),
        };
        let keys = self.world.world().segment_keys();
        let identities = self.world.world().identities();
        let keepers = rtdb_log::memory::BytelessKeepers::new(move |member| {
            Box::new(identities.issue(member.keeper, member.zone.clone()))
        });
        (
            PoolLog::over(rtdb_effects::system::monotonic(), Arc::new(hooked), keys, self.world.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
                .with_own_keepers(Arc::new(keepers)),
            handle,
        )
    }
}

struct Hooked {
    inner: Arc<MemoryLog>,
    hooks: Arc<Hooks>,
    roots: Arc<FakeRoots>,
}

impl Hooked {
    fn installed(&self, db: &DbRef, installed: &Versioned<Head>) {
        self.roots.head(db.clone(), &installed.value);
    }
}

impl logkeeper_contract::LogNode for Hooked {
    fn log_node(&self) -> logkeeper_contract::NodeId {
        logkeeper_contract::LogNode::log_node(&self.inner)
    }
}

impl Heads for Hooked {
    fn birth<'a>(&'a self, db: &'a DbRef, birth: logkeeper_contract::Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(async move {
            if let Some(error) = self.hooks.fault(LogCall::Birth) {
                return Err(error);
            }
            let born = self.inner.birth(db, birth).await?;
            self.installed(db, &born);
            Ok(born)
        })
    }

    fn retire_unborn(
        &self,
        order: logkeeper_contract::RetireUnborn,
    ) -> BoxFuture<'_, WriteResult<logkeeper_contract::RetireUnbornOutcome>> {
        self.inner.retire_unborn(order)
    }

    fn seal(&self, envelope: logkeeper_contract::SealEnvelope) -> BoxFuture<'_, WriteResult<Sealed>> {
        let hook = self.hooks.before_seal.lock().take();
        Box::pin(async move {
            if let Some(hook) = hook {
                hook().await;
            }
            if let Some(error) = self.hooks.fault(LogCall::Seal) {
                return Err(error);
            }
            let db = envelope.db().clone();
            let sealed = self.inner.seal(envelope).await?;
            self.installed(&db, sealed.head());
            let hook = self.hooks.after_seal.lock().take();
            if let Some(hook) = hook {
                hook().await;
            }
            Ok(sealed)
        })
    }

    fn set_annex<'a>(&'a self, db: &'a DbRef, expected: HeadVersion, annex: Bytes) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        self.inner.set_annex(db, expected, annex)
    }
}

impl HeadReads for Hooked {
    fn head<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Option<Versioned<Head>>>> {
        let forge = self.hooks.forge.lock().clone();
        Box::pin(async move {
            if let Some(refusal) = self.hooks.refusal(LogCall::Head) {
                return Err(refusal);
            }
            let mut read = HeadReads::head(&*self.inner, db).await?;
            if let (Some(forge), Some(read)) = (forge, read.as_mut()) {
                read.value = forge(read.value.clone());
            }
            let hook = self.hooks.after_head.lock().take();
            if let Some(hook) = hook {
                hook().await;
            }
            Ok(read)
        })
    }

    fn fresh<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, ReadResult<Fresh>> {
        HeadReads::fresh(&*self.inner, db)
    }

    fn feed<'a>(&'a self, db: &'a DbRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<logkeeper_contract::Feed>> {
        Box::pin(logkeeper_contract::feed_via(self, self, db, from, max))
    }
}

impl SegmentReads for Hooked {
    fn stamp<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<logkeeper_contract::Stamps>> {
        Box::pin(async move {
            if let Some(refusal) = self.hooks.refusal(LogCall::Witness) {
                return Err(refusal);
            }
            SegmentReads::stamp(&*self.inner, segment).await
        })
    }
    fn open_votes<'a>(
        &'a self, segment: &'a SegmentRef, max_links: usize,
    ) -> BoxFuture<'a, ReadResult<Option<(Lsn, logkeeper_contract::HeldVotes)>>> {
        Box::pin(async move {
            if let Some(refusal) = self.hooks.refusal(LogCall::Witness) {
                return Err(refusal);
            }
            SegmentReads::open_votes(&*self.inner, segment, max_links).await
        })
    }
    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Query>> {
        SegmentReads::query(&*self.inner, segment)
    }
    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<AcceptedPage>> {
        SegmentReads::read(&*self.inner, segment, from, max)
    }
    fn read_sealed<'a>(&'a self, segment: &'a SegmentRef, sealed: &'a logkeeper_contract::NamedCheckpoint, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<AcceptedPage>> {
        SegmentReads::read_sealed(&*self.inner, segment, sealed, from, max)
    }
    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<SegmentRef>>> {
        SegmentReads::predecessor(&*self.inner, segment)
    }
    fn genesis<'a>(&'a self, db: &'a logkeeper_contract::DbRef, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, ReadResult<SegmentRef>> {
        SegmentReads::genesis(&*self.inner, db, segment, members)
    }
    fn latest_seal<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<BatchSeal>>> {
        SegmentReads::latest_seal(&*self.inner, segment)
    }
    fn plain_batch<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<logkeeper_contract::PlainBatch>> {
        SegmentReads::plain_batch(&*self.inner, segment, at)
    }
    fn plain_batch_sealed<'a>(&'a self, segment: &'a SegmentRef, sealed: &'a logkeeper_contract::NamedCheckpoint, at: Lsn) -> BoxFuture<'a, ReadResult<logkeeper_contract::PlainBatch>> {
        SegmentReads::plain_batch_sealed(&*self.inner, segment, sealed, at)
    }
    fn seals_after<'a>(&'a self, segment: &'a SegmentRef, after: Lsn, through: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Vec<BatchSeal>>> {
        SegmentReads::seals_after(&*self.inner, segment, after, through, max)
    }
    fn seal_holding<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<BatchSeal>> {
        SegmentReads::seal_holding(&*self.inner, segment, at)
    }
    fn recovery_bound<'a>(&'a self, segment: &'a SegmentRef, held: &'a BatchSeal) -> BoxFuture<'a, ReadResult<logkeeper_contract::BatchSeal>> {
        SegmentReads::recovery_bound(&*self.inner, segment, held)
    }
    /// Faulted as [`LogCall::Query`], one round of every member, as Logkeeper's `FaultLog` faults it.
    fn quorum_fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<logkeeper_contract::QuorumFenceOutcome>> {
        Box::pin(async move {
            if let Some(refusal) = self.hooks.refusal(LogCall::Query) {
                return Err(refusal);
            }
            SegmentReads::quorum_fence(&*self.inner, segment).await
        })
    }
}

impl Maintenance for Hooked {
    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, WriteResult<FenceCertificate>> {
        Box::pin(async move {
            if let Some(error) = self.hooks.fault(LogCall::Fence) {
                return Err(error);
            }
            Maintenance::fence(&*self.inner, segment).await
        })
    }
    fn drop_segment_past<'a>(
        &'a self, segment: &'a SegmentRef, coverage: &'a logkeeper_contract::NamedCheckpoint,
        unheld: &'a dyn logkeeper_contract::UnheldSource,
    ) -> BoxFuture<'a, WriteResult<()>> {
        Maintenance::drop_segment_past(&*self.inner, segment, coverage, unheld)
    }
    fn drop_parked_orphan_key<'a>(
        &'a self, db: &'a logkeeper_contract::DbRef, id: logkeeper_contract::SegmentId,
        evidence: logkeeper_contract::ParkedEvidence<'a>,
    ) -> BoxFuture<'a, WriteResult<()>> {
        Maintenance::drop_parked_orphan_key(&*self.inner, db, id, evidence)
    }
    fn release<'a>(
        &'a self, db: &'a logkeeper_contract::DbRef, segment: logkeeper_contract::SegmentId,
        members: &'a [logkeeper_contract::Member],
    ) -> BoxFuture<'a, ReadResult<logkeeper_contract::ReleaseAnswer>> {
        Maintenance::release(&*self.inner, db, segment, members)
    }
}

impl Clock for Hooked {
    fn witness<'a>(&'a self, scope: &'a Scope) -> BoxFuture<'a, ReadResult<Witnessed>> {
        Box::pin(async move {
            if let Some(refusal) = self.hooks.refusal(LogCall::Witness) {
                return Err(refusal);
            }
            Clock::witness(&*self.inner, scope).await
        })
    }

}

pub fn sealed_certificate(head: &mut Head) -> Option<&mut FenceCertificate> {
    let (Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Checkpoint(checkpoint), .. })
        | Head::End { basis: RootBasis::Checkpoint(checkpoint), .. }) = head
    else {
        return None;
    };
    match &mut checkpoint.evidence {
        CheckpointEvidence::Sealed { fence_certificate, .. } => Some(fence_certificate),
        CheckpointEvidence::Committed { .. } => None,
    }
}

pub fn forged_signature(mut head: Head) -> Head {
    if let Some(certificate) = sealed_certificate(&mut head) {
        let reply = &mut certificate.replies[0];
        let signature = &reply.signature;
        let mut bytes = signature.signature().to_vec();
        bytes[0] ^= 1;
        reply.signature = logkeeper_contract::IdentitySignature::new(signature.chain().to_vec(), signature.scheme, bytes).unwrap();
    }
    head
}

pub fn forged_minority(mut head: Head) -> Head {
    if let Some(certificate) = sealed_certificate(&mut head) {
        certificate.replies.truncate(1);
    }
    head
}

struct Pools {
    logs: HashMap<Pool, PoolLog>,
}

#[async_trait::async_trait]
impl PoolLogs for Pools {
    async fn of(&self, pool: &Pool) -> Result<PoolLog> {
        self.logs
            .get(pool)
            .cloned()
            .ok_or_else(|| Anomaly::from_code(TEST, format!("no log for {pool}")))
    }
}

// -------------------------------------------------------------------------------------------------
// A node over the Pass C control plane

pub struct Node<L = MemoryLog> {
    pub acts: Arc<LifecycleActs>,
    pub seats: Arc<Seats>,
    pub due_runner: Arc<DueRunner>,
    /// The node's log of its first pool.
    pub log: PoolLog,
    /// The node's bare handle of its first pool, for a test's own calls as this node.
    handle: Arc<L>,
}

impl Node<MemoryLog> {
    /// The capability to write `db`'s segment, as this node's key.
    pub fn writer_of(&self, db: Db) -> Box<dyn LogWriter> {
        self.handle
            .writer_of(&self.log.database(db.0).db)
            .expect("this node writes the head's segment")
    }
}

impl<L> Node<L> {
    /// Creates a new database named `name` with `window`, born parked.
    pub async fn create(&self, registers: &DueStore, name: &str, window: Duration) -> Result<Db> {
        use rtdb_identity::{NodeIdentity, NodeSubject, PoolAddress, local::LocalAuthority, UrnSubjectCodec};
        use rtdb_tx::founder_authority::StaleWorkBound;

        let db = Db(uuid::Uuid::new_v4());
        let name = DatabaseName::parse(name)?;
        let cell = self.acts.cell();
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), UrnSubjectCodec::logkeeper())?;
        let subject = NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4())?, PoolAddress::control(cell.as_str())?);
        let now = wall.now().to_system_time().ok_or_else(|| Anomaly::from_code(CREATE, "The test clock is outside system time"))?;
        let control = NodeIdentity::obtain(&authority.caller(subject), authority.trust(), now).await?;
        registers.control_records().create_founder_authority(cell, db, self.acts.pool(), StaleWorkBound::Undeclared, &control).await?;
        let created = Created {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            window,
            custody: rtdb_history::disposal::Custody::Standalone,
            lineage_policy: LineagePolicy::Mutable,
            census: CensusRegister::ungrouped(),
            access: rtdb_database::attached::TenantAccess::for_local(
                rtdb_domain::names::CellName::try_from(self.acts.cell().to_string())?, "rtdb", rtdb_domain::tenant::AccountIncarnation::ROOT,
            )?,
            claim: IdClaim::First,
            custody_edep: None,
        };
        match self.acts.create(db, &name, created).await? {
            LifecycleOutcome::Created { database, .. } => Ok(database),
            other => Err(Anomaly::from_code(CREATE, format!("unexpected outcome {other:?}"))),
        }
    }

    /// Wakes `db` as a serving writer on this node.
    pub async fn wake(&self, db: Db) -> Result<Outcome> {
        self.acts.wake(db, rtdb_cell::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Serving).await
    }
}

pub fn node(
    registers: &DueStore,
    storage: &Arc<FakeStorage>,
    logs: Vec<(Pool, TestLog)>,
    name: &str,
    me: KeyDigest,
) -> Node {
    let logs = logs
        .into_iter()
        .map(|(pool, log)| {
            let bound = log.bind(&pool, &storage.roots);
            (pool, bound)
        })
        .collect();
    node_with_logs(registers, storage, logs, name, me)
}

/// A keeper cell with the scoped head register used to select terminal and move evidence.
pub struct ScopedLogs {
    keepers: logkeeper_testkit::MemoryKeepers,
    heads: Arc<logkeeper::MemoryRegisters>,
    keys: Arc<logkeeper_testkit::MemorySegmentKeys>,
}

impl ScopedLogs {
    pub fn new() -> Self {
        let keepers = logkeeper_testkit::MemoryKeepers::new(3, 3, QUIET.as_millis() as u64).in_cell(test_cell()).unwrap();
        let keys = Arc::new(logkeeper_testkit::MemorySegmentKeys::new());
        keepers.read_keys(keys.copies());
        Self { keepers, heads: Arc::new(logkeeper::MemoryRegisters::new()), keys }
    }

    pub fn node(&self, registers: &DueStore, storage: &Arc<FakeStorage>, pools: Vec<Pool>, name: &str, me: KeyDigest)
        -> Node<logkeeper::Log> {
        self.node_with_registers(registers, storage, pools, name, me, self.heads.clone())
    }

    /// Rewrites `db`'s stored head at `version`, as if that many head writes had preceded it.
    pub async fn advance_head(&self, db: &DbRef, version: HeadVersion) {
        let key = logkeeper::head_key(db);
        let (stored, tag) = logkeeper::Objects::get(self.heads.as_ref(), &key).await.unwrap().unwrap();
        let mut record = rtdb_log::scoped_head::decode_head_record(&stored).unwrap();
        let mut advanced = stored.strip_suffix(record.bytes().as_slice()).unwrap().to_vec();
        record.version = version;
        advanced.extend_from_slice(&record.bytes());
        logkeeper::Objects::put_if(self.heads.as_ref(), &key, advanced.into(), logkeeper::Condition::Matches(tag)).await.unwrap();
    }

    pub fn forged_move_view(&self) -> Arc<ForgedMoveView> {
        Arc::new(ForgedMoveView { inner: self.heads.clone(), state: Mutex::new(MoveView::Original) })
    }

    /// This cell's head registers, behind a port that can refuse head writes and the reads after one.
    pub fn refusing_heads(&self) -> Arc<RefusingHeads> {
        Arc::new(RefusingHeads { inner: self.heads.clone(), refusals: AtomicUsize::new(0), reads: Mutex::new(ReadGate::Served) })
    }

    pub fn node_with_registers(
        &self, registers: &DueStore, storage: &Arc<FakeStorage>, pools: Vec<Pool>, name: &str,
        me: KeyDigest, heads: Arc<dyn logkeeper::Objects>,
    ) -> Node<logkeeper::Log> {
        use rtdb_log::keeper::{LogTier, Placement};

        let logs = pools.into_iter().map(|pool| {
            let cell = test_cell();
            let pool_id = pool_id(&pool).unwrap();
            let scope = Scope { cell: cell.clone(), pool: pool_id.clone() };
            let port = self.keepers.port(me, LogNode(u128::from(me[0])), cell.clone(), pool_id.clone());
            let own_keepers = port.clone();
            let tier = LogTier::new(
                rtdb_log::keeper::KeeperBoundary::standard(port, Placement::Static(self.keepers.members())),
                heads.clone(),
                cell, pool_id, QUIET.as_millis() as u64, logkeeper::LogConfig::new(QUIET), self.keepers.identities(),
                self.keys.clone(), storage.roots.clone(), rtdb_log::keeper::node_ports(&rtdb_effects::system::effects())).unwrap();
            let log = tier.log().unwrap();
            let pool_log = PoolLog::new(Arc::clone(&log), self.keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
                .with_scoped_heads(tier.scoped_heads()).with_own_keepers(own_keepers);
            (pool, (pool_log, log))
        }).collect();
        node_with_logs(registers, storage, logs, name, me)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadGate { Served, UntilWrite, Refused }

/// Refuses the next head writes `Busy`, which changes nothing in the register, or every read after the next head write.
pub struct RefusingHeads {
    inner: Arc<logkeeper::MemoryRegisters>,
    refusals: AtomicUsize,
    reads: Mutex<ReadGate>,
}

impl RefusingHeads {
    pub fn refuse(&self, writes: usize) { self.refusals.store(writes, Ordering::SeqCst); }
    pub fn outstanding(&self) -> usize { self.refusals.load(Ordering::SeqCst) }
    pub fn refuse_reads_after_next_write(&self) { *self.reads.lock() = ReadGate::UntilWrite; }
    pub fn refuses_reads(&self) -> bool { *self.reads.lock() == ReadGate::Refused }
}

impl logkeeper::Objects for RefusingHeads {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
        if self.refuses_reads() { return Box::pin(std::future::ready(Err(logkeeper::RegisterError::Busy))); }
        logkeeper::Objects::get(self.inner.as_ref(), key)
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: logkeeper::Condition)
        -> BoxFuture<'a, std::result::Result<logkeeper::Tag, logkeeper::RegisterError>> {
        let head = rtdb_log::scoped_head::decode_head_record(&bytes).is_some();
        if head && self.refusals.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok() {
            return Box::pin(std::future::ready(Err(logkeeper::RegisterError::Busy)));
        }
        Box::pin(async move {
            let written = logkeeper::Objects::put_if(self.inner.as_ref(), key, bytes, condition).await?;
            let mut reads = self.reads.lock();
            if head && *reads == ReadGate::UntilWrite { *reads = ReadGate::Refused; }
            Ok(written)
        })
    }
}

enum MoveView { Original, Armed, Forged }

/// Corrupts the checkpoint certificate seen by one node while preserving the authoritative head.
pub struct ForgedMoveView {
    inner: Arc<logkeeper::MemoryRegisters>,
    state: Mutex<MoveView>,
}

impl ForgedMoveView {
    pub fn arm(&self) { *self.state.lock() = MoveView::Armed; }
    pub fn was_read(&self) -> bool { matches!(*self.state.lock(), MoveView::Forged) }
}

impl logkeeper::Objects for ForgedMoveView {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
        Box::pin(async move {
            let Some((bytes, tag)) = logkeeper::Objects::get(self.inner.as_ref(), key).await? else { return Ok(None); };
            let mut state = self.state.lock();
            if matches!(*state, MoveView::Original) { return Ok(Some((bytes, tag))); }
            let Some(mut record) = rtdb_log::scoped_head::decode_head_record(&bytes) else { return Ok(Some((bytes, tag))); };
            let original = record.bytes();
            let Some(prefix) = bytes.strip_suffix(original.as_slice()) else { return Ok(Some((bytes, tag))); };
            let forged = forged_signature(record.head.clone());
            if forged == record.head { return Ok(Some((bytes, tag))); }
            record.head = forged;
            *state = MoveView::Forged;
            let mut replaced = prefix.to_vec();
            replaced.extend_from_slice(&record.bytes());
            Ok(Some((replaced.into(), tag)))
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: logkeeper::Condition)
        -> BoxFuture<'a, std::result::Result<logkeeper::Tag, logkeeper::RegisterError>> {
        logkeeper::Objects::put_if(self.inner.as_ref(), key, bytes, condition)
    }
}

fn node_with_logs<L>(
    registers: &DueStore, storage: &Arc<FakeStorage>, logs: Vec<(Pool, (PoolLog, Arc<L>))>, name: &str, me: KeyDigest,
) -> Node<L> {
    let databases: Arc<dyn WriterDatabases> = storage.databases();
    let pool = logs[0].0.clone();
    let (log, handle) = logs[0].1.clone();
    let pools: Arc<dyn PoolLogs> = Arc::new(Pools {
        logs: logs.into_iter().map(|(pool, (log, _))| (pool, log)).collect(),
    });
    let cell = Cell::new("c");
    let node_id = NodeId::new(name);
    let effects = rtdb_effects::system::effects();
    let tenancies = Arc::new(Residency::new(usize::MAX, usize::MAX));
    let seats = Arc::new(Seats::new(SeatsParts {
        cell: cell.clone(),
        pool: pool.clone(),
        node: node_id.clone(),
        me,
        own: log.clone(),
        databases: Arc::clone(&databases),
        registers: registers.clone(),
        residency: Arc::clone(&tenancies),
    }));
    let pool_heads = PoolHeads::new(
        cell.clone(),
        pool.clone(),
        log.clone(),
        Arc::clone(&pools),
        registers.control_records(),
    );
    let node_heads = Arc::new(NodeHeads::new(
        pool_heads,
        Arc::clone(&seats),
        pools,
        Arc::clone(effects.monotonic()),
        Arc::clone(effects.wall()),
    ));
    let reporter = CellDueReporter::new(registers.clone(), cell.clone(), pool.clone(), name);
    let acts = Arc::new(LifecycleActs::new(
        cell.clone(),
        pool.clone(),
        tenancies,
        registers.control_records(),
        reporter,
        node_heads,
        rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let due_memory = Arc::clone(&databases.opener().settings().memory);
    let pool_work = Arc::new(NodePoolDueWork::new(
        Arc::clone(effects.wall()),
        cell.clone(),
        pool.clone(),
        registers.clone(),
        log.clone(),
        databases,
        Arc::clone(&acts),
    ));
    let executor = Arc::new(NodeDueExecutor::new(NodeDueParts {
        cell: cell.clone(),
        pool: pool.clone(),
        acts: Arc::clone(&acts),
        pool_acts: Arc::new(OnlyNode(Arc::clone(&acts))),
        monotonic: Arc::clone(effects.monotonic()),
        registers: registers.clone(),
        memory: due_memory,
        log: log.clone(),
        work: pool_work,
        wall: Arc::clone(effects.wall()),
        disposal: Arc::new(NoControlProcess),
        incidents: Arc::new(rtdb_observe::recording::IncidentRecorder::default()),
    }));
    let due_runner = Arc::new(DueRunner::new(DueRunnerParts {
        cell,
        pool,
        node: node_id.clone(),
        monotonic: Arc::clone(effects.monotonic()),
        wall: Arc::clone(effects.wall()),
        config: DueRunnerConfig::standard(logkeeper_contract::ClockBounds::DEFAULT).unwrap(),
        registers: registers.clone(),
        executor,
        ownership: Arc::new(EveryShard),
        claims: Arc::default(),
    }));
    Node { acts, seats, due_runner, log, handle }
}

/// The acts of a pool whose only node this is.
struct OnlyNode(Arc<LifecycleActs>);

#[async_trait::async_trait]
impl rtdb_cell::lifecycle::desk::ActDispatcher for OnlyNode {
    async fn dispatch(
        &self, _: &Pool, act: rtdb_cell::lifecycle::desk::LifecycleAct, _: &rtdb_cell_membership::dispatch::DispatchBudget,
    ) -> Result<rtdb_cell_records::records::LifecycleOutcome> { self.0.act(act).await }
    async fn read(
        &self, _: &Pool, read: rtdb_cell::lifecycle::desk::LifecycleRead, _: &rtdb_cell_membership::dispatch::DispatchBudget,
    ) -> Result<rtdb_cell::lifecycle::desk::LifecycleReadAnswer> { self.0.read(read).await }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

pub fn registers() -> DueStore {
    DueStore::in_memory()
}

pub fn pool(name: &str) -> Pool {
    Pool::new(name)
}

pub async fn head(log: &PoolLog, db: Db) -> Versioned<Head> {
    log.database(db.0).head().await.expect("head")
}

/// Wakes and parks `db` on `node`, returning the checkpoint its parked head now carries.
pub async fn parked_checkpoint(node: &Node, db: Db) -> Checkpoint {
    assert_eq!(node.wake(db).await.expect("wake"), Outcome::Writing { db });
    node.acts.park(db).await.expect("park");
    head(&node.log, db)
        .await
        .value
        .checkpoint()
        .cloned()
        .expect("a park from Hot carries a checkpoint")
}

pub fn evidence() -> LossEvidence {
    LossEvidence {
        keepers: vec![1, 2],
        replaced: Vec::new(),
        terminated: vec!["i-0abc".into(), "i-0def".into()],
        statement: "both instances terminated in the console".into(),
        confirmed: true,
    }
}

/// `log`'s seal of `db` to `Hot` from `expected`: the installed head and the capability to write its segment.
pub async fn wake_as(log: &DatabaseLog, expected: HeadVersion) -> (Versioned<Head>, Box<dyn LogWriter>) {
    match log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, expected, Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap() {
        Sealed::Hot { head, writer } => (head, writer),
        Sealed::Settled(head) => panic!("a wake returns the writer, not {head:?}"),
    }
}

pub async fn advertise(registers: &DueStore, pool: &Pool, name: &str, me: KeyDigest) {
    let node = NodeId::new(name);
    let record = MemberRecord {
        node: node.clone(),
        instance: Default::default(),
        revision: None,
        zone: "a".into(),
        role: MemberRole::Node {
            writer_key: me,
            addr: format!("{name}:7000"),
            client: None,
            serves_cache: false,
            cache: None,
            schemas: Default::default(),
            draining: false,
        },
        expires_at_millis: wall_millis() + 3_600_000,
        utilization: 0.0,
        writer_append_capacity: None,
        placement_load: None,
        evidence: None,
    };
    let records = registers.control_records();
    let key = records.member_key(pool, &node).expect("key");
    records.members().create(&key, &record).await.expect("advertise");
}

/// The member name that a genesis written by `me` binds: the log node of a [`ScopedLogs`] node.
pub fn log_member(me: KeyDigest) -> String {
    uuid::Uuid::from_u128(u128::from(me[0])).to_string()
}

/// Ends the lease of the member `name` as if it had stopped renewing.
pub async fn expire(registers: &DueStore, pool: &Pool, name: &str) {
    let records = registers.control_records();
    let key = records.member_key(pool, &NodeId::new(name)).expect("key");
    let mut member = records.members().read(&key).await.expect("read").expect("an advertised member");
    member.value.expires_at_millis = 0;
    records.members().cas(rtdb_store::register::Expected::held(&member.tag), &member.value).await.expect("expire").applied().expect("one writer");
}

pub fn wall_millis() -> i64 {
    rtdb_effects::system::wall().now().as_millis().max(0)
}

