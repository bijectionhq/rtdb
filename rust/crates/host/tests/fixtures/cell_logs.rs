//! One cell's databases over one storage domain, logged on in-process keepers, for tests.
//!
//! Databases are born `Cold`, a writer is woken or failed over by a seal of its own key, and a reader opens from the
//! root the head names, or from the newest root object and the segments above it while the database is awake.

use rtdb_unit_store::unit_store::UnitStore;
use std::{sync::Arc, time::Duration};

use logkeeper_contract::{
    CellId, Clock, DbRef, Ending, Feed, Head, Heads, EvidenceVerifier, KeyDigest, Lsn, Maintenance, Next, HeadReads, Record, RootBasis, Scope, Sealed, SegmentReads, Versioned,
};
use rtdb_log::{CellLimits, DatabaseLog, checked_head, log_anomaly, memory::KeeperCell, no_writer, write_anomaly};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, ForkCut, ForkRoot};
use rtdb_writer::recovery::Won;
use rtdb_writer::{DatabaseOpener, WriterHandle};
const BELOW_ROOT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.cell-logs/below-root", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));
const FORK_AT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.cell-logs/fork-at", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));

/// The node that only reads the register: it seals nothing, so its key is never a segment's writer.
const OBSERVER: u8 = 0;

/// The node [`CellLogs::end`] parks an awake database through.
const ENDING_NODE: u8 = 250;

/// How long the cell's keepers wait on a silent writer.
const QUIET: Duration = Duration::from_millis(100);

/// Passive: one cell's databases, their heads and segments on in-process keepers ([`KeeperCell`]) and their objects in
/// one storage domain, as the cell's nodes act on them. Node `n` writes under the key `[n; 32]`.
#[derive(Clone)]
pub struct CellLogs {
    keepers: KeeperCell,
    monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
    capacity: Option<Arc<rtdb_log::append_capacity::AppendCapacity>>,
    limits: CellLimits,
    storage: DatabaseOpener,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    store: Arc<UnitStore>,
    scoped_heads: bool,
    faulty: Option<FaultyAppends>,
}

/// What a test does to the appends of node [`FaultyAppends::NODE`].
#[derive(Clone)]
pub struct FaultyAppends {
    /// Fails an append that then never reaches a keeper.
    pub lost: Arc<logkeeper_testkit::FaultLog<logkeeper::Log>>,
    /// Rewrites or holds the reply to an append that the keepers took, one entry for each append.
    pub replies: Arc<std::sync::Mutex<std::collections::VecDeque<rtdb_log::seat::test_support::AckRewrite>>>,
}

impl FaultyAppends {
    pub const NODE: u8 = 1;

    fn wrap(&self, mut won: Won) -> Won {
        let (writer, _) = rtdb_log::seat::test_support::InterceptAck::new(won.writer, Arc::clone(&self.replies));
        won.writer = Box::new(writer);
        won
    }
}

impl CellLogs {
    /// The same log, whose node [`FaultyAppends::NODE`] appends as the test says.
    pub fn with_faulty_appends(mut self) -> (Self, FaultyAppends) {
        let faulty = FaultyAppends {
            lost: Arc::new(logkeeper_testkit::FaultLog::new(self.handle(FaultyAppends::NODE))), replies: Arc::default(),
        };
        self.faulty = Some(faulty.clone());
        (self, faulty)
    }

    pub fn with_append_capacity(mut self, clock: Arc<dyn logkeeper_contract::effects::Monotonic>) -> Self {
        let config = logkeeper::LogConfig::new(QUIET);
        let depth = std::num::NonZeroUsize::new(config.pipeline_depth).expect("positive keeper pipeline depth");
        self.capacity = Some(Arc::new(rtdb_log::append_capacity::AppendCapacity::new(depth, clock)));
        self
    }

    pub fn keeper_set(&self) -> &rtdb_log::memory::KeeperSet {
        self.keepers.keeper_set()
    }

    pub fn wal_sample(&self) -> rtdb_log::memory::WalSample {
        self.keepers.wal_sample().expect("only the keepers of a placed cell write files")
    }

    /// `store` is the store `storage` was opened over, which holds every database's root objects, and `jobs` plans and
    /// builds the domain's compactions. The register fetches the roots its checkpoints name from `storage`'s root
    /// objects, as a node's log does.
    pub fn new(storage: DatabaseOpener, jobs: Arc<rtdb_maintenance::jobs::DomainJobs>, store: Arc<UnitStore>) -> Self {
        Self::over(KeeperCell::new(QUIET, Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).expect("in-process keepers start"), storage, jobs, store)
    }

    /// Keepers that write files, whose clock the caller moves along with the host's: a profile measures their work.
    pub fn on_disk(storage: DatabaseOpener, jobs: Arc<rtdb_maintenance::jobs::DomainJobs>, store: Arc<UnitStore>) -> Self {
        Self::over(KeeperCell::on_disk(QUIET, Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).expect("in-process keepers start"), storage, jobs, store)
    }

    fn over(keepers: KeeperCell, storage: DatabaseOpener, jobs: Arc<rtdb_maintenance::jobs::DomainJobs>, store: Arc<UnitStore>) -> Self {
        Self { keepers, monotonic: rtdb_effects::system::monotonic(), capacity: None, limits: CellLimits::TEST_DEFAULT, storage, jobs, store, scoped_heads: false, faulty: None }
    }

    /// Virtual-clock deterministic keepers driven by `monotonic`: zero OS threads, zero `spawn_blocking`,
    /// zero real-time clock drift.
    pub fn simulated(
        storage: DatabaseOpener,
        jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
        store: Arc<UnitStore>,
        monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
    ) -> Self {
        // A successor can choose another store in a failed keeper's zone.
        let keepers = KeeperCell::simulated_cluster(
            6, 3, QUIET, Arc::new(logkeeper_testkit::MemorySegmentKeys::new()),
            Arc::clone(&monotonic), store.keys().entropy().clone(),
        ).expect("simulated in-process keepers start");
        Self { keepers, monotonic, capacity: None, limits: CellLimits::TEST_DEFAULT, storage, jobs, store, scoped_heads: false, faulty: None }
    }

    /// The same log, whose databases open from here on under `storage`, a reconfiguration of this cell's own.
    pub fn with_storage(&self, storage: DatabaseOpener) -> Self {
        Self { storage, ..self.clone() }
    }

    /// The same log, whose databases open from here on under the cell's `limits`.
    pub fn with_limits(self, limits: CellLimits) -> Self {
        Self { limits, ..self }
    }

    /// Sets every keeper's clock to `micros`, which never lies before the time last set.
    pub fn set_time(&self, micros: i64) {
        self.keepers.set_time(micros);
    }

    /// Moves the keepers' witnessed interval on to `[lower, upper]`, where it does not lie past it already.
    pub fn reach_interval(&self, lower: i64, upper: i64) {
        let now = self.keepers.interval();
        self.keepers.set_interval(now.0.max(lower), now.1.max(upper));
    }

    /// Lets time pass every write sent so far, so that an erase sent next has its stamp ([`KeeperCell::pass_writes`]). A test
    /// about that wait does not call this.
    pub fn pass_writes(&self) {
        self.keepers.pass_writes(self.storage.settings().wall.now().as_micros());
    }

    /// Replaces `keeper` with one that lost its media and whose clock reads `micros`, which may lie before the cell's.
    pub fn replace_keeper(&self, keeper: logkeeper_contract::KeeperId, micros: i64) {
        self.keepers.replace_keeper(keeper, micros);
    }

    /// Replaces every keeper with one that lost its media, each clock reading `micros`; no database may be awake.
    pub fn replace_keepers(&self, micros: i64) {
        self.keepers.replace_keepers(micros);
    }

    pub fn storage(&self) -> &DatabaseOpener {
        &self.storage
    }

    /// The domain's job planning and building, which a writer's job loop dispatches.
    pub fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> {
        &self.jobs
    }

    pub fn key(node: u8) -> KeyDigest {
        [node; 32]
    }

    /// The cell and pool every database of this register lives in.
    pub fn scope() -> Scope {
        Scope { cell: CellId::new("cell").expect("a valid cell name"), pool: logkeeper_testkit::test_pool("pool") }
    }

    /// The verifier of the register's keepers' identities, as the cell CA's.
    pub fn verifier(&self) -> Arc<dyn EvidenceVerifier> {
        self.keepers.verifier()
    }

    /// A fresh log client of node `node`.
    pub fn handle(&self, node: u8) -> logkeeper::Log {
        self.keepers.handle(node, self.storage.parent_roots())
    }

    /// `db_id`'s log, as node `node` calls the register through `log`.
    pub fn database_log<L>(&self, log: Arc<L>, db_id: Uuid) -> DatabaseLog
    where
        L: logkeeper_contract::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        let claims = self.keepers.claims(log.log_node(), self.storage.parent_roots());
        let mut pool = rtdb_log::PoolLog::over(Arc::clone(&self.monotonic), log, self.keepers.segment_keys(), self.verifier(), self.limits, Self::scope())
            .with_claims(claims);
        if let Some(capacity) = &self.capacity { pool = pool.with_append_capacity(Arc::clone(capacity)); }
        pool.with_own_keepers(self.keepers.own_keepers(OBSERVER)).database(db_id)
    }

    /// Uses the keeper-selected writer epoch when a head update changes only its annex.
    pub fn with_scoped_heads(mut self) -> Self {
        self.scoped_heads = true;
        self
    }

    fn default_log(&self, node: u8, db_id: Uuid) -> DatabaseLog {
        if self.scoped_heads {
            let (log, registers) = self.keepers.scoped_handle(
                node, self.storage.parent_roots(), rtdb_fold_persisted::durable_roots::cold_root_time,
            );
            return self.database_log(log, db_id).pool().with_scoped_heads(registers).database(db_id);
        }
        if let Some(faulty) = self.faulty.as_ref().filter(|_| node == FaultyAppends::NODE) {
            return self.database_log(Arc::clone(&faulty.lost), db_id);
        }
        self.database_log(Arc::new(self.handle(node)), db_id)
    }

    pub fn observer(&self, db_id: Uuid) -> DatabaseLog {
        self.default_log(OBSERVER, db_id)
    }

    pub fn keeper_time(&self, db_id: Uuid) -> rtdb_log::KeeperTime {
        rtdb_log::KeeperTime::new(&self.observer(db_id))
    }

    /// Sets the keepers' clocks so their verified witnessed interval is `[lower, upper]`, neither bound before the one
    /// last set.
    pub fn set_keeper_interval(&self, lower: i64, upper: i64) {
        self.keepers.set_interval(lower, upper);
    }

    /// A [`rtdb_log::KeeperTime`] whose clock always returns `Refusal::Unreachable`.
    pub fn unwitnessed_keeper_time(&self, db_id: Uuid) -> rtdb_log::KeeperTime {
        struct UnreachableClock;
        impl Clock for UnreachableClock {
            fn witness<'a>(&'a self, _scope: &'a Scope) -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::Witnessed>> {
                Box::pin(async { Err(logkeeper_contract::Refusal::Unreachable) })
            }
        }
        let mut log = self.observer(db_id);
        log.clock = Arc::new(UnreachableClock);
        rtdb_log::KeeperTime::new(&log)
    }

    pub async fn head(&self, db_id: Uuid) -> Result<Versioned<Head>> {
        self.observer(db_id).head().await.map_err(log_anomaly)
    }

    /// Creates `db_id`'s head, born `Cold` on the empty root with the default window.
    pub async fn create(&self, db_id: Uuid) -> Result<Versioned<Head>> {
        self.create_windowed(db_id, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await
    }

    /// Creates `db_id`'s head, born `Cold` on the empty root keeping `window`, as its creator does: its root object
    /// first, then its head.
    pub async fn create_windowed(&self, db_id: Uuid, window: std::time::Duration) -> Result<Versioned<Head>> {
        self.bear(db_id, &ColdImage::empty(window, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?).await
    }

    /// Creates `child` parked on its empty birth root `cold`, as its creator does: its root object first, then its head.
    pub async fn bear(&self, child: Uuid, cold: &ColdImage) -> Result<Versioned<Head>> {
        rtdb_fold_persisted::durable_roots::put_birth_root(self.store.as_ref(), child, cold, None).await?;
        let log = self.observer(child);
        log.create(cold.root.clone()).await.map_err(write_anomaly)
    }

    /// Creates `child` parked on `parent`'s root published through `at` with top-page digest `root`, read as `cut`, one
    /// fork deeper than `parent`, keeping `window` from its first cut: its root object first, then its head, adopted on
    /// `RootBasis::Fork` over the checkpoint `parent`'s root object at `at` carries, capped there.
    pub async fn bear_fork(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32], cut: ForkCut, window: std::time::Duration) -> Result<ColdImage> {
        let inherited = rtdb_fold_persisted::durable_roots::object_at(self.store.as_ref(), parent, Lsn(at), rtdb_fold_persisted::durable_roots::RootNamed::Catalog(root)).await?;
        let RootBasis::Checkpoint(checkpoint) = inherited.basis.clone() else {
            return Err(Anomaly::from_code(FORK_AT, "A fork inherits a root its flush checkpointed"));
        };
        let ColdRoot::Root(source) = inherited.decode()? else { panic!("a fork inherits a root that its parent published") };
        let frontier = source.root_publish.frontier;
        let depth = inherited.depth()? + 1;
        let basis = RootBasis::Fork { cap: checkpoint.through, parent: checkpoint };
        let fork = ForkRoot { parent, at, frontier, root, cut, depth, window: rtdb_fold_persisted::durable_roots::birth_window(window)?, birth_time: rtdb_value::timestamp::Timestamp(0), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])), filtered: None, shared: None, owed: Vec::new(), custody_edep: None, witnessed_floor: None };
        let cold = ColdImage::of(&ColdRoot::Fork(fork), basis.clone())?;
        rtdb_fold_persisted::durable_roots::put_birth_root(self.store.as_ref(), child, &cold, None).await?;
        self.observer(child).adopt_fork(cold.root.clone(), basis).await.map_err(write_anomaly)?;
        Ok(cold)
    }

    /// Ends `db_id`'s log as a drop does, parking it first through a writer of node `ENDING_NODE` while it is awake, and
    /// answers the witness its disposal takes; once ended, the witness of that end. A drop is the terminal seal with
    /// an empty memo, at the parked head's `through`.
    pub async fn end(&self, db_id: Uuid) -> Result<rtdb_log::ended::LogEnded> {
        let mut current = self.head(db_id).await?;
        if let Head::Hot { .. } = current.value {
            let writer = self.writer(db_id, ENDING_NODE).await?;
            let parked = writer.park_cold().await?;
            current = writer.seal_parked(parked).await?;
        }
        if let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = current.value {
            let log = self.observer(db_id);
            let end = Next::End(Ending::Terminal { expected_end: through, memo: bytes::Bytes::new() });
            current = log.heads.seal(logkeeper_contract::SealEnvelope::new(&log.db, current.version, end)).await.map_err(write_anomaly)?.into_head();
        }
        rtdb_log::ended::LogEnded::checked(db_id, rtdb_log::ended::EndWitness::Drop(&current.value))
    }

    /// Builds in this process every compaction `writer`'s root of `db_id` offers, and has `writer` accept each one, as a
    /// writer's job loop does with no workers to dispatch to.
    pub async fn compact_all(&self, db_id: Uuid, writer: &WriterHandle) -> Result<()> {
        use rtdb_maintenance::jobs::{JobBuilder, JobReply};
        let Some(root) = writer.job_root().await? else { return Ok(()) };
        let worker = &self.jobs;
        let cancellation = tokio_util::sync::CancellationToken::new();
        for request in self.jobs.compaction_requests(db_id, root).await? {
            if let Some(built) = worker.build(&request, &cancellation).await? {
                writer.accept_job(request, JobReply::Built(built)).await?;
            }
        }
        Ok(())
    }

    /// Where `db` lives in this cell, as Logkeeper names it.
    pub fn parent_ref(&self, db: Uuid) -> DbRef {
        self.observer(db).db
    }

    /// What `db_id`'s history has committed: its segment's committed end while it is awake, what its head records
    /// otherwise.
    pub async fn committed(&self, db_id: Uuid) -> Result<Lsn> {
        let head = self.head(db_id).await?;
        match head.value.segment() {
            Some(segment) => Ok(self.handle(OBSERVER).query(&segment).await.map_err(log_anomaly)?.commit),
            None => Ok(head.value.recorded()),
        }
    }

    /// Node `node`'s writer of `db_id`. A parked database wakes from its root. An awake one is failed over: the keepers
    /// stop hearing from the writer its head names and, `q` later, node `node` seals over that writer's segment and
    /// opens from what the genesis walk finds. Node `node` sealing over its own segment is a restart on the same node.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> Result<WriterHandle> {
        self.open_writer(node, self.default_log(node, db_id), None).await
    }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: rtdb_writer::SeatGrant) -> Result<WriterHandle> {
        self.open_writer(node, self.default_log(node, db_id), Some(grant)).await
    }

    /// [`Self::writer`], with node `node` calling the register through `log`: its own handle, or one that wraps it.
    pub async fn writer_on<L>(&self, db_id: Uuid, node: u8, log: Arc<L>) -> Result<WriterHandle>
    where
        L: logkeeper_contract::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        self.open_writer(node, self.database_log(log, db_id), None).await
    }

    async fn open_writer(&self, node: u8, log: DatabaseLog, grant: Option<rtdb_writer::SeatGrant>) -> Result<WriterHandle> {
        let db_id = log.database();
        let current = log.head().await.map_err(log_anomaly)?;
        checked_head(&log, &current.value)?;
        let won = match current.value.clone() {
            Head::Cold(..) => {
                let sealed = log.heads.seal(logkeeper_contract::SealEnvelope::new(&log.db, current.version, Next::Hot { checkpoint: None, last_allowed: None })).await.map_err(write_anomaly)?;
                let Sealed::Hot { head, writer } = sealed else { return Err(no_writer()) };
                let root = ColdImage::of_cold_head(&current.value).ok_or_else(no_writer)?;
                Won { log, writer, version: head.version, root, tail: Vec::new() }
            }
            Head::Hot { writer, segment, .. } => {
                if writer != Self::key(node) {
                    self.keepers.silence(segment, writer).await;
                }
                let checkpoint = rtdb_fold_persisted::durable_roots::publication::PublishedCheckpoint::newest_in(self.store.as_ref(), db_id, segment).await?
                    .map(|published| published.into_checkpoint());
                let sealed = log.heads.seal(logkeeper_contract::SealEnvelope::new(&log.db, current.version, Next::Hot { checkpoint, last_allowed: None })).await.map_err(write_anomaly)?;
                let Sealed::Hot { head, writer } = sealed else { return Err(no_writer()) };
                Won::failover(log, writer, self.store.as_ref(), head).await?
            }
            Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
        };
        let won = match &self.faulty {
            Some(faulty) if node == FaultyAppends::NODE => faulty.wrap(won),
            _ => won,
        };
        let database = self.storage.writer_database(db_id).await?;
        match grant {
            Some(grant) => database.open_writer_with_grant(won, grant).await?,
            None => database.open_writer(won).await?,
        };
        Ok(database)
    }

    /// The committed record at `at`, from the change feed of `db_id`; `None` past the committed end.
    pub async fn record(&self, db_id: Uuid, at: Lsn) -> Result<Option<Record>> {
        let log = self.observer(db_id);
        match log.head_reads.feed(&log.db, at, 1).await.map_err(log_anomaly)? {
            Feed::Records { records, .. } => Ok(records.into_iter().find(|(position, _)| *position == at).map(|(_, record)| record)),
            Feed::History { .. } => {
                Err(Anomaly::from_code(BELOW_ROOT, "The position lies under a root"))
            }
        }
    }

    /// A reader of `db_id` that never appends. It opens from the root a `Cold` head names; while the database is awake,
    /// from the newest root object and every committed record of the segments above it. Its fresh reads ask the
    /// register.
    pub async fn reader(&self, db_id: Uuid) -> Result<WriterHandle> {
        let log = self.observer(db_id);
        let head = log.head().await.map_err(log_anomaly)?;
        self.storage.reader_at_head(log, head, self.store.as_ref()).await
    }
}
