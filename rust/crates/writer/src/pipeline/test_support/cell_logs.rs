//! One cell's databases over one storage domain, logged on in-process keepers, for tests.
//!
//! Databases are born parked, a writer is woken or failed over by a seal of its own key, and a reader opens from the
//! root the head names, or from the newest root object and the segments above it while the database is awake.

use rtdb_unit_store::unit_store::UnitStore;
use std::{sync::Arc, time::Duration};

use rtdb_log::physical::{
    Clock, Ending, Feed, Head, Heads, Maintenance, Next, HeadReads, Sealed, SegmentReads, Versioned, HeadVersion,
    EvidenceVerifier, KeyDigest, Lsn, Record,
};
use rtdb_domain::placement::{DbRef, Scope};
use rtdb_log::{CellLimits, DatabaseLog, RootBasis, RootedCheckpoint, checked_head, log_anomaly, memory::KeeperCell, no_writer, write_anomaly};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, ForkCut, ForkRoot};
use crate::recovery::Won;
use super::gated::{Gate, GatedWriter};
use crate::{DatabaseOpener, pipeline::WriterCore};

/// The node that only reads the register: it seals nothing, so its key is never a segment's writer.
const OBSERVER: u8 = 0;

/// The node [`CellLogs::end`] parks an awake database through.
const ENDING_NODE: u8 = 250;

/// How long the cell's keepers wait on a silent writer.
const QUIET: Duration = Duration::from_millis(100);

/// Seals `log`'s head as `next`, as production does over a writer that stopped: a keeper that heard that writer too recently
/// names the rest of its quiet interval, and the seal is sent again after it.
pub(crate) async fn seal_after_quiet(log: &DatabaseLog, version: HeadVersion, next: Next) -> rtdb_log::physical::WriteResult<Sealed> {
    let mut waits = 8;
    loop {
        let sealed = log.heads().seal(rtdb_log::physical::SealEnvelope::new(&log.log_ref(), version, next.clone())).await;
        match sealed {
            Err(rtdb_log::physical::WriteFailure::Definite(rtdb_log::physical::Cause::NotSilent { remaining_ms })) if waits > 0 => {
                waits -= 1;
                tokio::time::sleep(Duration::from_millis(remaining_ms + 1)).await;
            }
            sealed => return sealed,
        }
    }
}

/// Waits until the keepers may pass a writer that stopped just now.
pub(crate) async fn past_quiet() { tokio::time::sleep(QUIET * 2).await; }

/// Passive: one cell's databases, their heads and segments on in-process keepers ([`KeeperCell`]) and their objects in
/// one storage domain, as the cell's nodes act on them. Node `n` writes under the key `[n; 32]`.
#[derive(Clone)]
pub struct CellLogs {
    keepers: KeeperCell,
    limits: CellLimits,
    storage: DatabaseOpener,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    store: Arc<UnitStore>,
}

impl CellLogs {
    /// `store` is the store `storage` was opened over, which holds every database's root objects, and `jobs` plans and
    /// builds the domain's compactions.
    pub fn new(storage: DatabaseOpener, jobs: Arc<rtdb_maintenance::jobs::DomainJobs>, store: Arc<UnitStore>) -> Self {
        let keepers = KeeperCell::new(QUIET, Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).expect("in-process keepers start");
        Self { keepers, limits: CellLimits::TEST_DEFAULT, storage, jobs, store }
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

    pub fn reach_time(&self, micros: i64) {
        self.keepers.reach_time(micros);
    }

    /// Replaces `keeper` with one that lost its media and whose clock reads `micros`, which may lie before the cell's.
    pub fn replace_keeper(&self, keeper: rtdb_log::physical::KeeperId, micros: i64) {
        self.keepers.replace_keeper(keeper, micros);
    }

    /// Replaces every keeper with one that lost its media, each clock reading `micros`; no database may be awake.
    pub fn replace_keepers(&self, micros: i64) {
        self.keepers.replace_keepers(micros);
    }

    /// Has the operator sign that the stores of the replaced keepers were destroyed.
    pub async fn attest_replaced_stores(&self) { self.keepers.attest_replaced_stores().await; }

    #[cfg(test)]
    pub(crate) fn keepers(&self) -> &KeeperCell { &self.keepers }

    pub fn storage(&self) -> &DatabaseOpener {
        &self.storage
    }

    #[cfg(test)]
    pub(crate) fn segment_keys(&self) -> Arc<dyn rtdb_log::physical::SegmentKeys> {
        self.keepers.segment_keys()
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
        rtdb_log::memory::named("cell", "pool")
    }

    /// The verifier of the register's keepers' identities, as the cell CA's.
    pub fn verifier(&self) -> Arc<dyn EvidenceVerifier> {
        self.keepers.verifier()
    }

    /// A fresh log client of node `node`.
    pub fn handle(&self, node: u8) -> logkeeper::Log {
        self.keepers.handle(node)
    }

    /// `db_id`'s log, as node `node` calls the register through `log`.
    pub fn database_log<L>(&self, log: Arc<L>, db_id: Uuid) -> DatabaseLog
    where
        L: rtdb_log::physical::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        self.pool_log(log).database(db_id)
    }

    /// The pool's log, as a node calls the register through `log`.
    pub fn pool_log<L>(&self, log: Arc<L>) -> rtdb_log::PoolLog
    where
        L: rtdb_log::physical::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        let claims = self.keepers.claims(log.log_node());
        rtdb_log::PoolLog::over(rtdb_effects::system::monotonic(), log, self.keepers.segment_keys(), self.verifier(), self.limits, Self::scope())
            .with_claims(claims)
    }

    pub(crate) fn observer(&self, db_id: Uuid) -> DatabaseLog {
        self.database_log(Arc::new(self.handle(OBSERVER)), db_id)
    }

    pub(crate) fn scoped_log(&self, node: u8, db: Uuid) -> DatabaseLog {
        let (log, registers) = self.scoped_handle(node);
        self.database_log(log, db).pool().with_scoped_heads(registers).database(db)
    }

    pub(crate) fn scoped_handle(&self, node: u8) -> (Arc<logkeeper::Log>, Arc<rtdb_log::scoped_head::ScopedHeadRegisters>) {
        self.keepers.scoped_handle(node)
    }

    pub fn keeper_time(&self, db_id: Uuid) -> rtdb_log::KeeperTime {
        rtdb_log::KeeperTime::new(&self.observer(db_id))
    }

    /// Sets the keepers' clocks so their verified witnessed interval is `[lower, upper]`, neither bound before the one
    /// last set.
    pub fn set_keeper_interval(&self, lower: i64, upper: i64) {
        self.keepers.set_interval(lower, upper);
    }

    pub async fn head(&self, db_id: Uuid) -> Result<Versioned<Head>> {
        self.observer(db_id).head().await.map_err(log_anomaly)
    }

    /// Creates `db_id`'s head, born parked on the empty root with the default window.
    pub async fn create(&self, db_id: Uuid) -> Result<Versioned<Head>> {
        self.create_windowed(db_id, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await
    }

    /// Creates `db_id`'s head, born parked on the empty root keeping `window`, as its creator does: its root object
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
    /// fork deeper than `parent`, keeping `window` from its first cut: its root object first, on `RootBasis::Fork` over the
    /// checkpoint that `parent`'s root object at `at` carries, then its head.
    pub async fn bear_fork(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32], cut: ForkCut, window: std::time::Duration) -> Result<ColdImage> {
        let inherited = rtdb_fold_persisted::durable_roots::object_at(self.store.as_ref(), parent, Lsn(at), rtdb_fold_persisted::durable_roots::RootNamed::Catalog(root)).await?;
        let RootBasis::Checkpoint(checkpoint) = inherited.basis.clone() else {
            return Err(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.cell-logs/fork-at", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "A fork inherits a root its flush checkpointed"));
        };
        let ColdRoot::Root(source) = inherited.decode()? else { panic!("a fork inherits a root that its parent published") };
        let frontier = source.root_publish.frontier;
        let depth = inherited.depth()? + 1;
        let basis = RootBasis::Fork { parent: checkpoint };
        let birth_time = self.keeper_time(parent).witness().await?.upper();
        let fork = ForkRoot { parent, at, frontier, root, cut, depth, window: rtdb_fold_persisted::durable_roots::birth_window(window)?, birth_time, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])), shared: None, owed: Vec::new(), custody_edep: None, witnessed_floor: None };
        let cold = ColdImage::of(&ColdRoot::Fork(fork), basis)?;
        rtdb_fold_persisted::durable_roots::put_birth_root(self.store.as_ref(), child, &cold, None).await?;
        self.observer(child).create(cold.root.clone()).await.map_err(write_anomaly)?;
        Ok(cold)
    }

    /// Ends `db_id`'s log as a drop does, parking it first through a writer of node `ENDING_NODE` while it is awake, and
    /// answers the witness its disposal takes; once ended, the witness of that end. A drop is the terminal seal with
    /// an empty memo, at the parked head's `through`.
    pub async fn end(&self, db_id: Uuid) -> Result<rtdb_log::ended::LogEnded> {
        let mut current = self.head(db_id).await?;
        if let Head::Open { .. } = current.value {
            let mut writer = self.writer(db_id, ENDING_NODE).await?;
            let parked = writer.seat_lifecycle().park_cold().await?;
            current = writer.seat_lifecycle().seal_parked(parked).await?;
        }
        if let Head::Sealed { cut, .. } = &current.value {
            let log = self.observer(db_id);
            let end = Next::End(Ending::Closed { expected_end: cut.through, memo: bytes::Bytes::new() });
            current = log.heads().seal(rtdb_log::physical::SealEnvelope::new(&log.log_ref(), current.version, end)).await.map_err(write_anomaly)?.into_head();
        }
        rtdb_log::ended::LogEnded::checked(db_id, rtdb_log::ended::EndWitness::Drop(&current))
    }

    /// Seals a declared loss from an open head using the checkpoint its successor inherited, or none at its empty birth basis.
    pub async fn declare_loss(&self, lost: Uuid, successor: Uuid, at: u64) -> Result<rtdb_log::lost_end::LostEnd> {
        use rtdb_log::physical::LossEvidence;

        let image = rtdb_fold_persisted::durable_roots::newest_object_through(self.store.as_ref(), lost, Some(Lsn(at))).await?
            .filter(|image| image.through == Lsn(at)).expect("a durable loss point has a root object");
        let durable = match image.basis {
            RootBasis::Checkpoint(checkpoint) => Some(self.rooted(*checkpoint).await?),
            RootBasis::Empty | RootBasis::Fork { .. } => None,
            _ => panic!("a durable loss point has a checkpoint or an empty birth basis"),
        };
        let head = self.head(lost).await?;
        let Head::Open { genesis, .. } = head.value else {
            panic!("a declared loss seals an open predecessor");
        };
        let keepers: Vec<_> = genesis.members[..2].iter().map(|member| member.keeper).collect();
        let log = self.scoped_log(OBSERVER, lost);
        let now = self.keeper_time(lost).witness().await?.lower().0;
        // An answer of a keeper that the evidence names refutes it, so the lost ones are silent while the head is sealed. Fresh
        // ones take their places after it.
        for &keeper in &keepers {
            assert!(self.keepers.keeper_set().stop(keeper), "a lost keeper ran before");
        }
        tokio::time::sleep(QUIET).await;
        let ending = rtdb_log::terminal::LogEnding::Lost {
            evidence: LossEvidence { keepers: keepers.clone(), statement: bytes::Bytes::from_static(b"lost quorum") },
            durable,
            successor: Some(rtdb_log::succession::Successor { pool: Self::scope().pool, db: successor }),
        };
        let sealed = log.seal_terminal_at(head.version, ending, Lsn(at), bytes::Bytes::from_static(b"{}")).await;
        for &keeper in &keepers { self.replace_keeper(keeper, now); }
        let sealed = sealed.map_err(write_anomaly)?.into_head();
        rtdb_log::lost_end::LostEnd::checked(lost, &sealed)
    }

    /// The root that the parked or ended `head` of `db_id` names, read back from its object.
    pub(crate) async fn image_of(&self, db_id: Uuid, head: &Versioned<Head>) -> ColdImage {
        self.storage.parent_roots().image_of_head(&self.parent_ref(db_id), head).await.unwrap().expect("the head names a root")
    }

    /// `checkpoint` with the proof that its root object is stored.
    async fn rooted(&self, checkpoint: rtdb_log::physical::Checkpoint) -> Result<RootedCheckpoint> {
        let root = rtdb_log::ProvenRoot::of_checkpoint(self.storage.parent_roots().as_ref(), &checkpoint).await.map_err(log_anomaly)?;
        Ok(root.rooted(checkpoint).expect("a proof is of the checkpoint it was read for"))
    }

    /// Records what `lost` lost, as the pass that releases its log does, so what is left of it may go.
    pub async fn record_loss(&self, lost: rtdb_log::lost_end::LostEnd) -> Result<()> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref())
            .record_lost_cut(lost, rtdb_frame_evidence::frame_header::FrameCoordinates::default()).await
    }

    /// Builds in this process every compaction `writer`'s root of `db_id` offers, and has `writer` accept each one, as a
    /// writer's job loop does with no workers to dispatch to.
    pub async fn compact_all(&self, db_id: Uuid, writer: &mut WriterCore) -> Result<()> {
        use rtdb_maintenance::jobs::{JobBuilder, JobReply};
        let Some(root) = writer.flush_read().job_root() else { return Ok(()) };
        let worker = &self.jobs;
        let cancellation = tokio_util::sync::CancellationToken::new();
        for request in self.jobs.compaction_requests(db_id, root).await? {
            if let Some(built) = worker.build(&request, &cancellation).await? {
                writer.flush_writer().accept_job(&request, JobReply::Built(built)).await?;
            }
        }
        Ok(())
    }

    /// Where `db` lives in this cell.
    pub fn parent_ref(&self, db: Uuid) -> DbRef {
        self.observer(db).db
    }

    /// What `db_id`'s history has committed, after a fresh quorum has published its target.
    pub async fn committed(&self, db_id: Uuid) -> Result<Lsn> {
        Ok(rtdb_log::FreshProbe::new(self.observer(db_id)).cut().await?.position())
    }

    /// Node `node`'s writer of `db_id`. A parked database wakes from its root. An awake one is failed over: the keepers
    /// stop hearing from the writer its head names and, `q` later, node `node` seals over that writer's segment and
    /// opens from what the genesis walk finds. Node `node` sealing over its own segment is a restart on the same node.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> Result<WriterCore> {
        self.writer_on(db_id, node, Arc::new(self.handle(node))).await
    }

    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: crate::SeatGrant) -> Result<WriterCore> {
        self.writer_on_with_grant(db_id, node, Arc::new(self.handle(node)), Some(grant)).await
    }

    /// [`Self::writer`], with node `node` calling the register through `log`: its own handle, or one that wraps it.
    pub async fn writer_on<L>(&self, db_id: Uuid, node: u8, log: Arc<L>) -> Result<WriterCore>
    where
        L: rtdb_log::physical::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        self.writer_on_with_grant(db_id, node, log, None).await
    }

    async fn writer_on_with_grant<L>(
        &self, db_id: Uuid, node: u8, log: Arc<L>, grant: Option<crate::SeatGrant>,
    ) -> Result<WriterCore>
    where
        L: rtdb_log::physical::LogNode + Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        self.open_writer_on(db_id, node, self.database_log(log, db_id), grant, None).await
    }

    /// [`Self::writer`], with `depth` append groups in flight at most and their outcomes held at `gate`.
    pub(crate) async fn gated_writer(&self, db_id: Uuid, node: u8, depth: std::num::NonZeroUsize, gate: &Arc<Gate>) -> Result<WriterCore> {
        let capacity = rtdb_log::append_capacity::AppendCapacity::new(depth, rtdb_effects::system::monotonic());
        let log = self.pool_log(Arc::new(self.handle(node))).with_append_capacity(Arc::new(capacity)).database(db_id);
        self.open_writer_on(db_id, node, log, None, Some(gate)).await
    }

    /// [`Self::writer`], with at most `burst` records in one group.
    pub(crate) async fn writer_in_groups_of(&self, db_id: Uuid, node: u8, burst: std::num::NonZeroUsize) -> Result<WriterCore> {
        let capacity = rtdb_log::append_capacity::AppendCapacity::new(std::num::NonZeroUsize::MIN, rtdb_effects::system::monotonic())
            .with_burst_capacity(burst);
        let log = self.pool_log(Arc::new(self.handle(node))).with_append_capacity(Arc::new(capacity)).database(db_id);
        self.open_writer_on(db_id, node, log, None, None).await
    }

    /// [`Self::writer`] of a node that measures its wall clock with `gap`, as every served node does.
    pub(crate) async fn measured_writer(&self, db_id: Uuid, node: u8, gap: &Arc<rtdb_log::wall_gap::WallGap>) -> Result<WriterCore> {
        let log = self.pool_log(Arc::new(self.handle(node))).with_wall_gap(Arc::clone(gap)).database(db_id);
        self.open_writer_on(db_id, node, log, None, None).await
    }

    async fn open_writer_on(
        &self, db_id: Uuid, node: u8, log: DatabaseLog, grant: Option<crate::SeatGrant>, gate: Option<&Arc<Gate>>,
    ) -> Result<WriterCore> {
        let current = log.head().await.map_err(log_anomaly)?;
        checked_head(&log, &current.value)?;
        let mut won = match current.value.clone() {
            Head::Sealed { .. } => {
                let sealed = seal_after_quiet(&log, current.version, Next::Open { checkpoint: None, last_allowed: None }).await.map_err(write_anomaly)?;
                let Sealed::Hot { head, writer } = sealed else { return Err(no_writer()) };
                let root = self.storage.parent_roots().image_of_head(&log.db, &current).await?.ok_or_else(no_writer)?;
                Won { log, writer, version: head.version, root, tail: Vec::new() }
            }
            Head::Open { writer, segment, .. } => {
                if writer != Self::key(node) {
                    self.keepers.silence(segment, writer).await;
                }
                let checkpoint = rtdb_fold_persisted::durable_roots::publication::PublishedCheckpoint::newest_in(self.store.as_ref(), db_id, segment).await?
                    .map(|published| published.into_checkpoint());
                let sealed = seal_after_quiet(&log, current.version, Next::Open { checkpoint, last_allowed: None }).await.map_err(write_anomaly)?;
                let Sealed::Hot { head, writer } = sealed else { return Err(no_writer()) };
                Won::failover(log, writer, self.store.as_ref(), head).await?
            }
            Head::Ended { .. } => return Err(Anomaly::gone("The database has ended")),
        };
        if let Some(gate) = gate {
            won.writer = Box::new(GatedWriter { inner: won.writer, gate: Arc::clone(gate) });
        }
        let mut database = self.storage.writer_state(db_id).await?;
        match grant {
            Some(grant) => database.seat_lifecycle().open_writer_with_grant(won, grant).await?,
            None => database.seat_lifecycle().open_writer(won).await?,
        };
        Ok(database)
    }

    /// The committed record at `at`, from the change feed of `db_id`; `None` past the committed end.
    pub async fn record(&self, db_id: Uuid, at: Lsn) -> Result<Option<Record>> {
        let log = self.observer(db_id);
        match log.head_reads().feed(&log.log_ref(), at, 1).await.map_err(log_anomaly)? {
            Feed::Records { records, .. } => Ok(records.into_iter().find(|(position, _)| *position == at).map(|(_, record)| record)),
            Feed::History { .. } => {
                Err(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.cell-logs/below-root", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound)), "The position lies under a root"))
            }
        }
    }

    /// A reader of `db_id` that never appends. It opens from the root that a parked head names; while the database is awake,
    /// from the newest root object and every committed record of the segments above it. Its fresh reads ask the
    /// register.
    pub async fn reader(&self, db_id: Uuid) -> Result<WriterCore> {
        let log = self.observer(db_id);
        let head = log.head().await.map_err(log_anomaly)?;
        self.storage.reader_state_at_head(log, head, self.store.as_ref()).await
    }
}
