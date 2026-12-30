//! The cell's test fixture: the logs of its pools on in-process keepers, an in-memory domain storage
//! fixture, and a node built over `LifecycleActs`, `Seats`, `NodeHeads`, `PoolHeads`, and `DueRunner`.

pub(crate) use std::collections::HashMap;
pub(crate) use std::sync::{Arc, OnceLock};
pub(crate) use std::time::Duration;

pub(crate) use async_trait::async_trait;
use futures::future::BoxFuture;
use rtdb_domain::time::{TimeOracle, TimeWindow};
pub(crate) use rtdb_domain::placement::{DbRef, PoolId, Scope};
pub(crate) use parking_lot::Mutex;
pub(crate) use rtdb_budget::memory::MemoryBudget;
pub(crate) use rtdb_cell::observed::{LogPlace, Observed};
pub(crate) use rtdb_cell_registers::pool_logs::{PoolLogs, ScopedLog};
pub(crate) use rtdb_cell::databases::WriterDatabases;
use rtdb_cell::{standings::CellStandings, test_support::keepers::CellKeepers};
pub(crate) use {rtdb_cell::decide::LossEvidence, rtdb_cell_records::outcome::Outcome};
pub(crate) use {rtdb_cell::maintenance::due_runner::{CellDueReporter, DueRunner, DueRunnerConfig, DueRunnerParts, ShardOwnership}, rtdb_cell::maintenance::executor::{NodeDueExecutor, NodeDueParts, NodePoolDueWork, RegisterDisposal}};

/// The fixture node owns every due-queue shard of its pool.
pub struct EveryShard;

impl ShardOwnership for EveryShard {
    fn owns(&self, _rank_key: &str, _now: rtdb_store::register::Millis) -> bool { true }
}

/// The fixture runs no control process, so a register disposal it asks for stays unanswered and backs off.
pub struct NoControlProcess;

#[async_trait::async_trait]
impl RegisterDisposal for NoControlProcess {
    async fn dispose(&self, claimed: &rtdb_cell::maintenance::due_queue::DueMarker) -> rtdb_value::error::Result<rtdb_cell::maintenance::due_runner::Disposal> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL_UNAVAILABLE,
            format!("No control process answers {} in this fixture", claimed.key())))
    }
}
pub(crate) use rtdb_cell::lifecycle::acts::{Created, LifecycleActs};
pub(crate) use rtdb_cell::lifecycle::desk::IdClaim;
pub(crate) use rtdb_cell::lifecycle::node_heads::NodeHeads;
pub(crate) use rtdb_cell::lifecycle::pool_heads::PoolHeads;
pub(crate) use rtdb_cell::lifecycle::seats::{Seats, SeatsParts};
use rtdb_cell::seat::SeatKind;
pub(crate) use rtdb_cell_registers::name::DatabaseName;
pub(crate) use rtdb_cell_registers::records::{ControlRecords, LifecycleOutcome, MemberRecord, MemberRole};
pub(crate) use rtdb_cell::maintenance::due_store::DueStore;
pub(crate) use rtdb_cell::residency::Residency;
pub(crate) use rtdb_erasure::ByReachability;
pub(crate) use rtdb_catalog::Limits;
pub(crate) use rtdb_keys::memory::{LocalKeyService, ManualLeaseClock};
pub(crate) use rtdb_log::RtdbLog;
use rtdb_log::{
    Admin, AppendBatch, Claim, CommitProof, CommitStream, DurableRoot, Frames, LogCursor, LostCut, MutationError, Settlement, SourceId,
    State, StorageRefusal, WriteReadiness, Writer,
};
pub(crate) use rtdb_store::register::{Cell, Db, NodeId, Pool};
pub(crate) use rtdb_domain::storage_domain::StorageDomain;
pub(crate) use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
pub(crate) use rtdb_value::error::{Anomaly, Result};
pub(crate) use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerParts, PoolPorts, WriterHandle};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_writer::opener::PoolPlace;
const CREATE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.testkit/create", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const TEST: rtdb_value::error::Code = rtdb_value::error::Code::new("test", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));

/// The one cell of the fixture.
const CELL: &str = "c";

/// The placement of `pool` in the fixture's cell.
fn scope_of(pool: &Pool) -> Scope {
    rtdb_cell_registers::pool_name::data_pool(pool.as_str()).expect("a data pool");
    let name = str::to_owned;
    Scope {
        cell: name(CELL).try_into().expect("a valid cell name"),
        pool: PoolId::new(name("domain").try_into().expect("a valid domain name"), name(pool.as_str()).try_into().expect("a valid pool name")),
    }
}

pub fn key(n: u8) -> [u8; 32] {
    [n; 32]
}

// -------------------------------------------------------------------------------------------------
// Storage fixture

/// The write fence of the cell, which refuses every write once a test closed it.
#[derive(Default)]
pub struct TestFence(std::sync::atomic::AtomicBool);

impl TestFence {
    pub fn close(&self) { self.0.store(true, std::sync::atomic::Ordering::SeqCst); }
}

impl rtdb_domain::write_fence::CellWriteFence for TestFence {
    fn check(&self, _: &rtdb_domain::names::CellName) -> BoxFuture<'_, std::result::Result<(), rtdb_domain::write_fence::WriteRefusal>> {
        let closed = self.0.load(std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move { if closed { Err(rtdb_domain::write_fence::WriteRefusal::Fenced) } else { Ok(()) } })
    }
    fn region(&self) -> Option<rtdb_domain::region_answer::RegionAnswer> { None }
    fn coverage(&self, _: uuid::Uuid) -> Option<rtdb_domain::write_fence::RegionCoverage> { None }
}

/// A lazily opened storage domain at a memory provider leaf, for cell tests.
pub struct FakeStorage {
    /// The fence that every node over this storage asks.
    pub fence: Arc<TestFence>,
    marks: OnceLock<rtdb_store::register::RegisterStore>,
    incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
    domain: OnceLock<TestDomain>,
    records: ControlRecords,
}

impl FakeStorage {
    /// The storage of the databases whose standings `registers` holds.
    pub fn new(registers: &DueStore) -> Self {
        Self { fence: Arc::default(), marks: OnceLock::new(), incidents: Arc::default(), domain: OnceLock::new(), records: registers.control_records() }
    }

    /// The storage domain's unit store, where a family's legal-hold slot lives (§2.10-H.19.0).
    pub fn unit_store(&self) -> Arc<UnitStore> { Arc::new(self.domain().units.clone()) }

    fn marks(&self) -> &rtdb_store::register::RegisterStore {
        self.marks.get_or_init(rtdb_store::register::RegisterStore::in_memory)
    }

    /// Marks an erase of `db` at `at` that its ledger does not hold, as if the entry had been lost.
    pub async fn lose_erase_entry(&self, db: Db, at: u64) {
        let marks = rtdb_erase_ledger::masking_mark::MaskingMarkRegisters::new(self.marks());
        marks.open_masking_mark("test", db).await.unwrap();
        marks.advance_masking_mark("test", db, at, None, 1).await.unwrap();
    }

    /// The incidents that the domain's databases recorded since the last call.
    pub fn incidents(&self) -> Vec<rtdb_observe::Incident> { self.incidents.take() }

    /// The domain's passes, as the due work of a node over `log` builds them.
    pub fn erasure(&self, log: &ScopedLog) -> rtdb_erasure::ErasureStorage {
        let databases = self.databases(log);
        databases.collection.erasure_for(&databases.opener.domain_floor())
    }

    /// The storage domain over a [`MemoryBlobStore`](rtdb_blob::memory::MemoryBlobStore) leaf opened through
    /// [`UnitStore::open_provider`], opened at the first call.
    fn domain(&self) -> &TestDomain { self.domain.get_or_init(|| self.open_domain()) }

    fn open_domain(&self) -> TestDomain {
        let effects = rtdb_effects::system::effects();
        let settings = DatabaseSettings {
            log_quota_bytes: None,
            staging_stock_bytes: 64 << 20,
            monotonic: Arc::clone(effects.monotonic()),
            wall: Arc::clone(effects.wall()),
            limits: Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: MemoryBudget::new(64 << 20),
            buffer_bytes: 1 << 20,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::lineage::fork_fence::FENCE_LEASE,
        };
        let keyrings = rtdb_keys::memory::memory_keyrings(Arc::new(ManualLeaseClock::default())).expect("in-memory keyrings open");
        let (opened, retirement) = rtdb_blob::memory::MemoryBlobStore::new("test")
            .open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let (units, spaces) = UnitStore::open_provider(
            &std::env::temp_dir(), opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off,
        ).expect("a unit store opens over the leaf");
        let (keys, key_retirement) = LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
        let name = StorageDomain::new("test").unwrap();
        let standings = Arc::new(CellStandings::new(Cell::new(CELL), self.records.clone()));
        let collection = Arc::new(rtdb_erasure::DomainCollection::new(
            ByReachability::new(key_retirement),
            rtdb_erasure::CollectionParts {
                cell: Cell::new(CELL),
                domain: name.clone(),
                units: units.clone(),
                keys: keys.clone(),
                options: rtdb_erasure::ErasureOptions::new(
                    settings.pass_resources(), Duration::from_secs(5 * 60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
                ),
                registers: rtdb_store::register::RegisterStore::new(spaces.registers),
                incidents: self.incidents.clone(),
                terminals: None,
                objects: rtdb_unit_store::retirement::ObjectRetirement::new(Arc::new(retirement)),
                standings: standings.clone(),
            },
        ).unwrap());
        TestDomain { name, units, keys, settings, standings, collection }
    }

    /// The domain's databases as one node over `log` opens them.
    fn databases(&self, log: &ScopedLog) -> Arc<TestDatabases> {
        let TestDomain { name, units, keys, settings, standings, collection } = self.domain();
        let masking_marks = rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
            self.marks().clone(), name.as_str().to_owned(), Arc::clone(units.keys().clock()),
        );
        let opener = DatabaseOpener::new(OpenerParts {
            log: Arc::clone(&log.log),
            place: PoolPlace { cell: log.scope.cell.clone(), pool: log.scope.pool.clone() },
            standings: standings.clone(),
            interpreters: rtdb_writer::OpenerInterpreters::aligned(),
            domain: name.clone(),
            units: units.clone(),
            keys: keys.clone(),
            settings: settings.clone(),
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::default()),
            incidents: self.incidents.clone(),
            reclaim: collection.clone(),
            ports: PoolPorts { masking_marks: Some(masking_marks), write_fence: Some(self.fence.clone()), ..PoolPorts::isolated() },
        }).expect("fresh root cache");
        let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
            rtdb_maintenance::MergeConfig::new(std::env::temp_dir()),
            name.clone(), units.clone(), Arc::clone(opener.page_cache()), Arc::clone(&settings.lineage_secrets), collection.clone(),
            rtdb_maintenance::derived_kinds::DerivedKinds::default(), Arc::clone(&settings.memory),
            Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), opener.masking_marks().cloned(),
        ));
        Arc::new(TestDatabases { opener, collection: Arc::clone(collection), jobs })
    }
}

/// What every node of the fixture shares of the storage domain.
struct TestDomain {
    name: StorageDomain,
    units: UnitStore,
    keys: Arc<LocalKeyService>,
    settings: DatabaseSettings,
    standings: Arc<CellStandings>,
    collection: Arc<rtdb_erasure::DomainCollection>,
}

/// The domain's databases on one node.
struct TestDatabases {
    opener: DatabaseOpener,
    collection: Arc<rtdb_erasure::DomainCollection>,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
}

#[async_trait]
impl WriterDatabases for TestDatabases {
    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle> {
        self.opener.reader_database(db_id.uuid()).await
    }

    fn opener(&self) -> &DatabaseOpener {
        &self.opener
    }

    fn collection(&self) -> &rtdb_erasure::DomainCollection {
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

/// The logs of every pool of the cell, on keepers whose clocks start at the time of the host.
#[derive(Clone)]
pub struct SharedLogs(CellKeepers);

impl Default for SharedLogs {
    fn default() -> Self {
        let effects = rtdb_effects::system::effects();
        let now = effects.wall().now().as_micros();
        Self(CellKeepers::new(&scope_of(&Pool::new("p")), now, effects))
    }
}

impl SharedLogs {
    /// The logs of `pool` as a new process with the key `[node; 32]` calls them.
    pub fn log(&self, node: u8, pool: &Pool) -> ScopedLog {
        let scope = scope_of(pool);
        ScopedLog { log: self.0.log(node, &scope), scope }
    }

    /// Moves the clock of every keeper on to `micros`. It goes on from there.
    pub fn set_time(&self, micros: i64) { self.0.set_time(micros) }

    /// The head registers refuse everything while they are down.
    pub fn set_heads_down(&self, down: bool) { self.0.cluster().set_heads_down(down) }

    /// The next write of a head takes effect, and its answer is lost.
    pub fn lose_head_reply(&self) { self.0.cluster().lose_head_replies(1) }

    /// The node `name` with the key `[node; 32]`, whose own pool is the first of `pools`.
    pub fn node(&self, registers: &DueStore, storage: &Arc<FakeStorage>, pools: &[Pool], name: &str, node: u8) -> Node {
        let logs = pools.iter().map(|pool| (pool.clone(), self.log(node, pool))).collect();
        node_with_logs(registers, storage, logs, name, key(node))
    }

    /// [`Self::node`] in the one pool `pool`, with a rival that comes before its first writer.
    pub fn raced_node(&self, registers: &DueStore, storage: &Arc<FakeStorage>, pool: &Pool, name: &str, node: u8) -> (Node, Arc<Rival>) {
        let ScopedLog { scope, log } = self.log(node, pool);
        let rival = Arc::<Rival>::default();
        let log = Arc::new(RacedLog { inner: log, rival: Arc::clone(&rival) });
        (node_with_logs(registers, storage, vec![(pool.clone(), ScopedLog { scope, log })], name, key(node)), rival)
    }
}

/// What runs once, after a node decided to open a writer and before its log hears of it.
#[derive(Default)]
pub struct Rival(Mutex<Option<BoxFuture<'static, ()>>>);

impl Rival {
    pub fn comes_first(&self, work: impl Future<Output = ()> + Send + 'static) { *self.0.lock() = Some(Box::pin(work)); }

    async fn come(&self) {
        let work = self.0.lock().take();
        if let Some(work) = work { work.await; }
    }
}

/// A log whose next writer opens behind a [`Rival`].
struct RacedLog {
    inner: Arc<dyn RtdbLog>,
    rival: Arc<Rival>,
}

impl TimeOracle for RacedLog {
    fn time_window(&self) -> BoxFuture<'_, Result<TimeWindow>> { self.inner.time_window() }
}

#[async_trait]
impl RtdbLog for RacedLog {
    async fn readiness(&self) -> WriteReadiness { self.inner.readiness().await }
    async fn birth(&self, database: DatabaseId, digest: [u8; 32]) -> std::result::Result<(), MutationError> {
        self.inner.birth(database, digest).await
    }
    async fn open_writer(&self, database: DatabaseId) -> std::result::Result<Writer, MutationError> {
        self.rival.come().await;
        self.inner.open_writer(database).await
    }
    async fn adopt(&self, database: DatabaseId) -> std::result::Result<Writer, MutationError> { self.inner.adopt(database).await }
    async fn state(&self, database: DatabaseId) -> std::result::Result<Option<State>, StorageRefusal> { self.inner.state(database).await }
    async fn tip(&self, database: DatabaseId) -> std::result::Result<Lsn, StorageRefusal> { self.inner.tip(database).await }
    async fn durable_root(&self, database: DatabaseId) -> std::result::Result<Option<DurableRoot>, StorageRefusal> {
        self.inner.durable_root(database).await
    }
    async fn settle(&self, claim: &Claim) -> std::result::Result<Settlement, StorageRefusal> { self.inner.settle(claim).await }
    fn read(&self, database: DatabaseId, first: Lsn, through: Lsn) -> std::result::Result<Frames, StorageRefusal> {
        self.inner.read(database, first, through)
    }
    fn verify_commit_proof(&self, database: DatabaseId, proof: &CommitProof) -> std::result::Result<LogCursor, StorageRefusal> {
        self.inner.verify_commit_proof(database, proof)
    }
    fn verify_payloads(&self, batch: &AppendBatch, proof: &CommitProof) -> std::result::Result<LogCursor, StorageRefusal> {
        self.inner.verify_payloads(batch, proof)
    }
    fn verify_loss(&self, database: DatabaseId, proof: &CommitProof) -> std::result::Result<LostCut, StorageRefusal> {
        self.inner.verify_loss(database, proof)
    }
    fn commits(&self, source: SourceId) -> CommitStream { self.inner.commits(source) }
    fn admin(&self) -> Admin { self.inner.admin() }
}

struct Pools {
    logs: HashMap<Pool, ScopedLog>,
}

#[async_trait::async_trait]
impl PoolLogs for Pools {
    async fn of(&self, pool: &Pool) -> Result<ScopedLog> {
        self.logs
            .get(pool)
            .cloned()
            .ok_or_else(|| Anomaly::from_code(TEST, format!("no log for {pool}")))
    }
}

// -------------------------------------------------------------------------------------------------
// A node over the Pass C control plane

pub struct Node {
    pub acts: Arc<LifecycleActs>,
    pub seats: Arc<Seats>,
    pub due_runner: Arc<DueRunner>,
    /// The node's log of its first pool.
    pub log: ScopedLog,
}

impl Node {
    /// What the cell and the log of the node's own pool say of `db`.
    pub async fn observed(&self, registers: &DueStore, db: Db) -> Observed {
        Observed::read(&registers.control_records(), self.acts.cell(), &self.log, db).await.expect("read").expect("a born database")
    }

    /// Wakes `db` on this node, parks it and answers what stands then.
    pub async fn parked(&self, registers: &DueStore, db: Db) -> Observed {
        assert_eq!(self.wake(db).await.expect("wake"), Outcome::Writing { db });
        self.acts.park(db).await.expect("park");
        let observed = self.observed(registers, db).await;
        assert!(observed.is_parked());
        observed
    }

    /// Creates a new database named `name` with `window`, born parked.
    pub async fn create(&self, registers: &DueStore, name: &str, window: Duration) -> Result<Db> {
        use rtdb_identity::{NodeIdentity, local::LocalAuthority, UrnSubjectCodec};
        use rtdb_identity_records::{NodeSubject, PoolAddress};
        use rtdb_domain::stale_work::StaleWorkBound;

        let db = Db(uuid::Uuid::new_v4());
        let name = DatabaseName::parse(name)?;
        let cell = self.acts.cell();
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(&wall), Duration::from_secs(60), UrnSubjectCodec::rtdb())?;
        let subject = NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4())?, PoolAddress::control(cell.as_str())?);
        let now = wall.now().to_system_time().ok_or_else(|| Anomaly::from_code(CREATE, "The test clock is outside system time"))?;
        let control = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), now).await?;
        registers.control_records().create_founder_authority(cell, db, self.acts.pool(), StaleWorkBound::Undeclared, &control).await?;
        let created = Created {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            window,
            access: rtdb_history::attachment::tenant_access::TenantAccess::for_local(
                rtdb_domain::names::CellName::try_from(self.acts.cell().to_string())?, "rtdb", rtdb_domain::tenant::AccountIncarnation::ROOT,
            )?,
            claim: IdClaim::First,
        };
        match self.acts.create(db, &name, created).await? {
            LifecycleOutcome::Created { database, .. } => Ok(database),
            other => Err(Anomaly::from_code(CREATE, format!("unexpected outcome {other:?}"))),
        }
    }

    /// Wakes `db` as a serving writer on this node.
    pub async fn wake(&self, db: Db) -> Result<Outcome<Db, Pool>> {
        self.acts.wake(db, rtdb_cell::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Serving).await
    }
}

fn node_with_logs(registers: &DueStore, storage: &Arc<FakeStorage>, logs: Vec<(Pool, ScopedLog)>, name: &str, me: [u8; 32]) -> Node {
    let (pool, log) = logs[0].clone();
    let databases: Arc<dyn WriterDatabases> = storage.databases(&log);
    let pools: Arc<dyn PoolLogs> = Arc::new(Pools { logs: logs.into_iter().collect() });
    let cell = Cell::new(CELL);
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
    let acts = Arc::new(LifecycleActs::new(rtdb_effects::system::monotonic(),
        cell.clone(),
        pool.clone(),
        tenancies,
        registers.control_records(),
        reporter,
        node_heads,
        rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND,
    ));
    let due_memory = Arc::clone(&databases.opener().settings().memory);
    let disposal = rtdb_cell::disposal::ended_disposal(
        Arc::clone(effects.wall()), cell.clone(), pool.clone(), registers.clone(), log.clone(), Arc::clone(&databases),
    );
    let pool_work = Arc::new(NodePoolDueWork::new(
        cell.clone(),
        pool.clone(),
        registers.clone(),
        log.clone(),
        databases,
        disposal,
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
        budget: Default::default(),
        cell,
        pool,
        node: node_id.clone(),
        monotonic: Arc::clone(effects.monotonic()),
        wall: Arc::clone(effects.wall()),
        config: DueRunnerConfig::standard(rtdb_domain::lapse::ClockBounds::DEFAULT).unwrap(),
        registers: registers.clone(),
        executor,
        ownership: Arc::new(EveryShard),
        claims: Arc::default(),
    }));
    Node { acts, seats, due_runner, log }
}

/// The acts of a pool whose only node this is.
struct OnlyNode(Arc<LifecycleActs>);

#[async_trait::async_trait]
impl rtdb_cell::lifecycle::desk::ActDispatcher for OnlyNode {
    async fn dispatch(
        &self, _: &Pool, act: rtdb_cell::lifecycle::desk::LifecycleAct, _: &rtdb_cell_membership::dispatch::DispatchBudget,
    ) -> Result<rtdb_cell_registers::records::LifecycleOutcome> { self.0.act(act).await }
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

pub fn evidence() -> LossEvidence {
    LossEvidence {
        keepers: vec![1, 2],
        terminated: vec!["i-0abc".into(), "i-0def".into()],
        statement: "both instances terminated in the console".into(),
        confirmed: true,
    }
}

pub async fn advertise(registers: &DueStore, pool: &Pool, name: &str, me: [u8; 32]) {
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

