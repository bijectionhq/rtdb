//! One cell's databases over one storage domain, logged on in-process keepers, for the erasure tests.
//!
//! Databases are born `Cold`, a writer is woken or failed over by a seal of its own key, and a reader opens from the
//! root the head names, or from the newest root object and the segments above it while the database is awake.

use rtdb_unit_store::unit_store::UnitStore;
use std::{sync::{Arc, atomic::{AtomicBool, Ordering}}, time::Duration};

use logkeeper_contract::{
    CellId, Clock, DbRef, Ending, Feed, Head, Heads, EvidenceVerifier, KeyDigest, Lsn, Maintenance, Next, HeadReads, Record, RootBasis, Scope, Sealed, SegmentReads, Versioned,
};
use rtdb_log::{CellLimits, DatabaseLog, checked_head, log_anomaly, memory::KeeperCell, no_writer, write_anomaly};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, ForkCut, ForkRoot};
use rtdb_writer::recovery::Won;
use rtdb_writer::{DatabaseOpener, WriterHandle};
use tokio::sync::Notify;

/// A one-shot barrier at the child's keeper-store append.
#[derive(Default)]
pub(crate) struct AppendBarrier {
    pub(crate) armed: AtomicBool,
    pub(crate) entered: Notify,
    pub(crate) release: Notify,
}

struct GatedWriter {
    inner: Arc<Box<dyn logkeeper_contract::Writer>>,
    barrier: Arc<AppendBarrier>,
}

impl logkeeper_contract::Writer for GatedWriter {
    fn segment(&self) -> &logkeeper_contract::SegmentRef { self.inner.segment() }

    fn installed_head(&self) -> &logkeeper_contract::Versioned<logkeeper_contract::Head> {
        self.inner.installed_head()
    }

    fn append_with_ceiling(
        &self,
        at: Lsn,
        records: Vec<Record>,
        max_wall_us: Option<i64>,
        start: logkeeper_contract::LeaseStart,
    ) -> logkeeper_contract::WriteResult<logkeeper_contract::Pending> {
        if !self.barrier.armed.swap(false, Ordering::SeqCst) {
            return self.inner.append_with_ceiling(at, records, max_wall_us, start);
        }
        let expected = logkeeper_contract::AppendExpectation::for_records(
            self.segment().id,
            at,
            &records,
            max_wall_us,
        ).ok_or(logkeeper_contract::WriteError::Definite(logkeeper_contract::Refusal::Malformed))?;
        let barrier = Arc::clone(&self.barrier);
        let writer = Arc::clone(&self.inner);
        let append = tokio::spawn(async move {
            barrier.entered.notify_one();
            barrier.release.notified().await;
            writer.append_with_ceiling(at, records, max_wall_us, logkeeper_contract::LeaseStart::none())?.await
        });
        Ok(logkeeper_contract::Pending::new(expected, start, Box::pin(async move { append.await.unwrap() })))
    }

    fn ready(&self) -> logkeeper_contract::BoxFuture<'_, ()> { self.inner.ready() }

    fn checkpoint(&self, through: Lsn, root: logkeeper_contract::Digest32, last_masking: Lsn)
        -> logkeeper_contract::ReadResult<logkeeper_contract::Checkpoint> {
        self.inner.checkpoint(through, root, last_masking)
    }

    fn committed_seal(&self, through: Lsn) -> logkeeper_contract::ReadResult<logkeeper_contract::BatchSeal> {
        self.inner.committed_seal(through)
    }

    fn committed_seal_holding(&self, at: Lsn) -> logkeeper_contract::ReadResult<logkeeper_contract::BatchSeal> {
        self.inner.committed_seal_holding(at)
    }

    fn stamps(&self) -> logkeeper_contract::BoxFuture<'_, logkeeper_contract::ReadResult<logkeeper_contract::Stamps>> {
        self.inner.stamps()
    }

    fn settle_live(
        &self,
    ) -> logkeeper_contract::BoxFuture<'_, logkeeper_contract::WriteResult<logkeeper_contract::LiveSettlement>> {
        self.inner.settle_live()
    }

    fn crowded(&self) -> bool { self.inner.crowded() }

    fn needs_reseal(&self) -> bool { self.inner.needs_reseal() }

    fn reseal(self: Box<Self>, checkpoint: Option<logkeeper_contract::Checkpoint>)
        -> logkeeper_contract::BoxFuture<'static, std::result::Result<Box<dyn logkeeper_contract::Writer>, logkeeper_contract::ResealFailed>> {
        let writer = Arc::into_inner(self.inner).expect("the test reseals without an outstanding append");
        writer.reseal(checkpoint)
    }
}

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
    limits: CellLimits,
    storage: DatabaseOpener,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    store: Arc<UnitStore>,
    append_barrier: Option<Arc<AppendBarrier>>,
}

impl CellLogs {
    /// `store` is the store `storage` was opened over, which holds every database's root objects, and `jobs` plans and
    /// builds the domain's compactions. The register fetches the roots its checkpoints name from `storage`'s root
    /// objects, as a node's log does.
    pub fn new(storage: DatabaseOpener, jobs: Arc<rtdb_maintenance::jobs::DomainJobs>, store: Arc<UnitStore>) -> Self {
        let keepers = KeeperCell::new(QUIET, Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).expect("in-process keepers start");
        Self { keepers, limits: CellLimits::TEST_DEFAULT, storage, jobs, store, append_barrier: None }
    }

    pub(crate) fn with_append_barrier(&self, append_barrier: Option<Arc<AppendBarrier>>) -> Self {
        Self { append_barrier, ..self.clone() }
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

    /// The keepers as a node of this pool asks them to release dropped segments.
    pub fn own_keepers(&self) -> Arc<dyn logkeeper::KeeperPort> {
        self.keepers.own_keepers(OBSERVER)
    }

    /// `db_id`'s log, as node `node` calls the register through `log`.
    pub fn database_log<L>(&self, log: Arc<L>, db_id: Uuid) -> DatabaseLog
    where
        L: logkeeper_contract::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        let claims = self.keepers.claims(log.log_node(), self.storage.parent_roots());
        rtdb_log::PoolLog::over(rtdb_effects::system::monotonic(), log, self.keepers.segment_keys(), self.verifier(), self.limits, Self::scope())
            .with_claims(claims)
            .with_own_keepers(self.keepers.own_keepers(OBSERVER))
            .database(db_id)
    }

    pub fn observer(&self, db_id: Uuid) -> DatabaseLog {
        self.database_log(Arc::new(self.handle(OBSERVER)), db_id)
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
        log.set_fixture_clock(Arc::new(UnreachableClock));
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
            return Err(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.cell-logs/fork-at", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "A fork inherits a root its flush checkpointed"));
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
            current = log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, current.version, end)).await.map_err(write_anomaly)?.into_head();
        }
        rtdb_log::ended::LogEnded::checked(db_id, rtdb_log::ended::EndWitness::Drop(&current.value))
    }

    /// Lets what is left of `lost` go, as the custodian's decision that no retention hold can cover it does.
    pub async fn free_loss(&self, lost: rtdb_log::lost_end::LostEnd) -> Result<()> {
        use rtdb_reclaim_ledger::collection::{CollectionRecords, LossHoldDecision, LossNamed};
        let records = CollectionRecords::new(self.store.as_ref());
        let line = rtdb_history::frame_header::FrameCoordinates::default();
        records.open_loss_holds(lost, line, 0).await?;
        let decided = records.decide_loss_holds(LossNamed::of(lost, line)?.admit(rtdb_history::disposal::Custody::Standalone, LossHoldDecision::Standalone).unwrap(), 0).await?;
        assert!(decided.is_some_and(|decided| decided.is_ok_and(|holds| holds.settled())));
        Ok(())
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
        self.writer_on(db_id, node, Arc::new(self.handle(node))).await
    }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: rtdb_writer::SeatGrant) -> Result<WriterHandle> {
        self.writer_on_with_grant(db_id, node, Arc::new(self.handle(node)), Some(grant)).await
    }

    /// [`Self::writer`], with node `node` calling the register through `log`: its own handle, or one that wraps it.
    pub async fn writer_on<L>(&self, db_id: Uuid, node: u8, log: Arc<L>) -> Result<WriterHandle>
    where
        L: logkeeper_contract::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        self.writer_on_with_grant(db_id, node, log, None).await
    }

    async fn writer_on_with_grant<L>(
        &self, db_id: Uuid, node: u8, log: Arc<L>, grant: Option<rtdb_writer::SeatGrant>,
    ) -> Result<WriterHandle>
    where
        L: logkeeper_contract::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        let log = self.database_log(log, db_id);
        let current = log.head().await.map_err(log_anomaly)?;
        checked_head(&log, &current.value)?;
        let mut won = match current.value.clone() {
            Head::Cold(..) => {
                let sealed = log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, current.version, Next::Hot { checkpoint: None, last_allowed: None })).await.map_err(write_anomaly)?;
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
                let sealed = log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.db, current.version, Next::Hot { checkpoint, last_allowed: None })).await.map_err(write_anomaly)?;
                let Sealed::Hot { head, writer } = sealed else { return Err(no_writer()) };
                Won::failover(log, writer, self.store.as_ref(), head).await?
            }
            Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
        };
        if let Some(barrier) = &self.append_barrier {
            won.writer = Box::new(GatedWriter { inner: Arc::new(won.writer), barrier: Arc::clone(barrier) });
        }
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
        match log.head_reads().feed(&log.db, at, 1).await.map_err(log_anomaly)? {
            Feed::Records { records, .. } => Ok(records.into_iter().find(|(position, _)| *position == at).map(|(_, record)| record)),
            Feed::History { .. } => {
                Err(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.cell-logs/below-root", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound)), "The position lies under a root"))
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
