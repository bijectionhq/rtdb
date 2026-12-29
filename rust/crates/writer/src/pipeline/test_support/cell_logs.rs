//! One cell's databases over one storage domain, logged on in-process keepers, for tests.
//!
//! The log is the real client over a Logkeeper cluster in this process. Databases are born at rest, and a writer takes a log
//! over once the writer before it is silent. A test sets only the time that a round of the keepers proves.

use std::{sync::{Arc, Mutex}, time::Duration};

use futures::future::BoxFuture;
use logkeeper::{
    Admin, ClusterId, KeeperId, Log, LogBackend, LogConfig, LogId, LogReader, LogRef, LogWriter, Refusal, ScopeId,
    StoreDestructionAuthority, StoreIncarnation, TrustedTime,
};
use logkeeper_contract::Signer;
use logkeeper_proto::{HeadReads, StoreDestroyed};
use logkeeper_testkit::{Node, TestCluster};
use rtdb_fold_persisted::{domain_reclaim::EndedDatabase, durable_roots::{ColdImage, ColdRoot, ForkCut, ForkRoot, RootBasis}};
use rtdb_log::{Adapter, DurableRoot, Frame, RtdbLog, State, StorageRefusal};
use rtdb_reclaim_ledger::collection::DisposalEnd;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use rtdb_writer_retention::standing::{End, memory::MemoryStandings};
use uuid::Uuid;

use super::{gated::Gate, region::Region};
use crate::{DatabaseOpener, pipeline::WriterCore};

/// The node that only reads: it opens no log.
const OBSERVER: u8 = 0;

/// The node [`CellLogs::end`] parks an awake database through.
const ENDING_NODE: u8 = 250;

/// How long a writer is silent before the keepers let another one take its log.
const QUIET: Duration = Duration::from_millis(100);

/// The bounds on now that every round of the keepers proves.
#[derive(Default)]
struct ProvenTime(Mutex<(u64, u64)>);

struct Timed {
    log: Log,
    time: Arc<ProvenTime>,
}

impl LogBackend for Timed {
    fn client(&self) -> &Log { &self.log }

    fn trusted_time(&self) -> BoxFuture<'_, std::result::Result<TrustedTime, Refusal>> {
        let (lower, upper) = *self.time.0.lock().unwrap();
        Box::pin(async move { Ok(TrustedTime { bound_us: lower, skew_us: upper - lower }) })
    }

    fn log_ref_of(&self, id: LogId) -> LogRef { self.log.log_ref_of(id) }
    fn reader(&self) -> LogReader { LogBackend::reader(&self.log) }
    fn writer(&self) -> LogWriter { LogBackend::writer(&self.log) }
    fn admin(&self) -> Admin { LogBackend::admin(&self.log) }
}

/// Passive: the keepers of one cell, and the time that they prove.
#[derive(Clone)]
pub struct CellKeepers {
    cluster: Arc<TestCluster>,
    time: Arc<ProvenTime>,
}

struct Operator(Signer);

impl StoreDestructionAuthority for Operator {
    fn statement<'a>(
        &'a self, cluster: &'a ClusterId, _scope: &'a ScopeId, keeper: KeeperId, store: StoreIncarnation,
    ) -> BoxFuture<'a, std::result::Result<Vec<u8>, Refusal>> {
        Box::pin(async move { Ok(StoreDestroyed::sign(cluster.clone(), keeper, store, &self.0).bytes()) })
    }
}

fn operator() -> Signer { Signer::from_seed(&[45; 32]) }

impl CellKeepers {
    pub fn new() -> Self {
        let mut config = LogConfig::new(QUIET);
        config.operator_key = Some(operator().public_key());
        let cluster = TestCluster::builder().config(config).build();
        Self { cluster: Arc::new(cluster), time: Arc::default() }
    }

    /// A new process of node `node` over the logs of the cell.
    pub fn log(&self, node: u8) -> Arc<dyn RtdbLog> {
        Arc::new(Adapter::bind(Timed { log: self.cluster.log(Node(usize::from(node))), time: Arc::clone(&self.time) }))
    }

    /// The cluster itself. A test stops a replica here, or cuts a node off.
    pub fn cluster(&self) -> &TestCluster { &self.cluster }

    /// Sets the bounds that a round proves from now on.
    pub fn set_interval(&self, lower: i64, upper: i64) {
        assert!(lower <= upper, "the keepers prove an interval");
        *self.time.0.lock().unwrap() = (lower.try_into().unwrap(), upper.try_into().unwrap());
    }
}

/// What a test has the seat of a writer ask.
#[derive(Clone, Copy, Default)]
struct Held<'a> {
    gate: Option<&'a Arc<Gate>>,
    region: Option<&'a Arc<Region>>,
}

/// Passive: one cell's databases, their logs on in-process keepers and their objects in one storage domain, as the cell's
/// nodes act on them.
#[derive(Clone)]
pub struct CellLogs {
    keepers: CellKeepers,
    storage: DatabaseOpener,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    store: Arc<UnitStore>,
    standings: Arc<MemoryStandings>,
    observer: Arc<dyn RtdbLog>,
}

impl CellLogs {
    /// `store` is the store `storage` was opened over, which holds every database's root objects, and `jobs` plans and
    /// builds the domain's compactions.
    pub fn new(
        keepers: CellKeepers, storage: DatabaseOpener, jobs: Arc<rtdb_maintenance::jobs::DomainJobs>, store: Arc<UnitStore>,
        standings: Arc<MemoryStandings>,
    ) -> Self {
        let observer = keepers.log(OBSERVER);
        Self { keepers, storage, jobs, store, standings, observer }
    }

    /// The same log, whose databases open from here on under `storage`, a reconfiguration of this cell's own.
    pub fn with_storage(&self, storage: DatabaseOpener) -> Self { Self { storage, ..self.clone() } }

    pub fn keepers(&self) -> &CellKeepers { &self.keepers }
    pub fn storage(&self) -> &DatabaseOpener { &self.storage }
    pub fn standings(&self) -> &Arc<MemoryStandings> { &self.standings }

    /// The domain's job planning and building, which a writer's job loop dispatches.
    pub fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }

    /// Sets the time that every round proves to exactly `micros`.
    pub fn set_time(&self, micros: i64) { self.keepers.set_interval(micros, micros); }

    /// Sets the bounds that every round proves.
    pub fn set_keeper_interval(&self, lower: i64, upper: i64) { self.keepers.set_interval(lower, upper); }

    /// The log as a node sees it that writes no database.
    pub fn observer_log(&self) -> Arc<dyn RtdbLog> { Arc::clone(&self.observer) }

    /// The opener of a new process of node `node`.
    pub fn opener(&self, node: u8) -> DatabaseOpener { self.storage.over_log(self.keepers.log(node)) }

    pub async fn state(&self, db: Uuid) -> Result<State> {
        self.observer.state(DatabaseId::from_uuid(db)).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| StorageRefusal::NotFound.anomaly())
    }

    /// The end of the log of `db`, as a fresh round of the keepers finds it.
    pub async fn committed(&self, db: Uuid) -> Result<Lsn> {
        self.observer.tip(DatabaseId::from_uuid(db)).await.map_err(StorageRefusal::anomaly)
    }

    /// The root that the log of `db` is installed on. `None` before its first one.
    pub async fn durable_root(&self, db: Uuid) -> Result<Option<DurableRoot>> {
        self.observer.durable_root(DatabaseId::from_uuid(db)).await.map_err(StorageRefusal::anomaly)
    }

    /// Creates `db`, born at rest on the empty root with the default window.
    pub async fn create(&self, db: Uuid) -> Result<()> {
        self.create_windowed(db, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await
    }

    /// [`Self::create`], keeping `window`.
    pub async fn create_windowed(&self, db: Uuid, window: Duration) -> Result<()> {
        self.bear(db, &ColdImage::empty(window, open_terms())?).await
    }

    /// Creates `child` at rest on its empty birth root `cold`, as its creator does: its root object first, then its log, then
    /// its record.
    pub async fn bear(&self, child: Uuid, cold: &ColdImage) -> Result<()> {
        rtdb_fold_persisted::durable_roots::put_birth_root(self.store.as_ref(), child, cold, None).await?;
        self.observer.birth(DatabaseId::from_uuid(child), cold.digest()).await.map_err(rtdb_log::MutationError::anomaly)?;
        self.standings.found(child);
        Ok(())
    }

    /// Creates `child` at rest on `parent`'s root through `at` with top-page digest `root`, read as `cut`, one fork deeper
    /// than `parent`, keeping `window` from its first cut.
    pub async fn bear_fork(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32], cut: ForkCut, window: Duration) -> Result<ColdImage> {
        use rtdb_fold_persisted::durable_roots::{RootNamed, birth_window, object_at};

        let inherited = object_at(self.store.as_ref(), parent, Lsn(at), RootNamed::Catalog(root)).await?;
        let own = inherited.basis.own().copied().expect("a fork inherits a root that its parent published");
        let ColdRoot::Root(source) = inherited.decode()? else { panic!("a fork inherits a root that its parent published") };
        let frontier = source.root_publish.frontier;
        let depth = inherited.depth()? + 1;
        let birth_time = self.observer.time_window().await?.upper();
        let fork = ForkRoot {
            parent, at, frontier, root, cut, depth, window: birth_window(window)?, birth_time, terms: open_terms(), shared: None,
            owed: Vec::new(), witnessed_floor: None,
        };
        let cold = ColdImage::of(&ColdRoot::Fork(fork), RootBasis::Fork { parent: own })?;
        self.bear(child, &cold).await?;
        Ok(cold)
    }

    /// Ends the log of `db` as a drop does, through a writer of node `ENDING_NODE` while it is awake, and answers what its
    /// disposal takes.
    pub async fn end(&self, db: Uuid) -> Result<EndedDatabase> {
        if let State::Writing(_) = self.state(db).await? {
            self.writer(db, ENDING_NODE).await?.seat_lifecycle().park_cold().await?;
        }
        let last_masking = self.image_of(db).await.last_masking;
        self.observer.admin().retire_log(DatabaseId::from_uuid(db)).await.map_err(rtdb_log::MutationError::anomaly)?;
        self.standings.end(db, End::Dropped);
        let state = self.state(db).await?;
        let State::Closed { through } = state else { panic!("a retired log is closed: {state:?}") };
        Ok(EndedDatabase::checked(db, Some(&state), DisposalEnd::Dropped { end: through.0 }, last_masking, None)
            .expect("a closed log shows its drop"))
    }

    /// Declares the log of `db` lost at its installed durable root, records the standing with `successor`, and returns the
    /// verified [`rtdb_reclaim_ledger::collection::ContinuedLoss`].
    pub async fn declare_loss(&self, db: Uuid, successor: Uuid) -> Result<rtdb_reclaim_ledger::collection::ContinuedLoss> {
        let database = DatabaseId::from_uuid(db);
        let _opened = match self.state(db).await? {
            State::Writing(_) => None,
            State::Parked { .. } => Some(self.observer.open_writer(database).await.map_err(rtdb_log::MutationError::anomaly)?),
            State::Closed { .. } | State::Lost { .. } => {
                return Err(rtdb_value::error::Anomaly::gone("the log is already ended"));
            }
        };
        let client = self.keepers.cluster().log(Node(usize::from(OBSERVER)));
        let name = client.log_ref_of(LogId(db.as_u128()));
        let head = client.head(&name).await.map_err(|e| StorageRefusal::from(e.refusal(logkeeper::Lsn(0))).anomaly())?
            .ok_or_else(|| StorageRefusal::NotFound.anomaly())?;
        let segment = head.value.segment().expect("writing log has an open segment").clone();
        let operated = client.clone().with_operator(Arc::new(Operator(operator())))
            .map_err(|e| StorageRefusal::from(e).anomaly())?;
        let destroyed: Vec<_> = segment.members().iter().take(2).cloned().collect();
        for member in &destroyed {
            let replica = self.keepers.cluster().replicas()
                .find(|replica| self.keepers.cluster().keeper_id(*replica) == member.keeper).unwrap();
            self.keepers.cluster().crash(replica);
            operated.declare_store_destroyed(&name.owner.scope, member.keeper, member.store).await
                .map_err(|e| rtdb_log::MutationError::from(e).anomaly())?;
        }
        let lost = self.observer.admin().declare_loss(database).await.map_err(rtdb_log::MutationError::anomaly)?;
        drop(_opened);
        for replica in self.keepers.cluster().replicas() {
            if !self.keepers.cluster().is_up(replica) { self.keepers.cluster().wipe(replica); }
        }
        self.standings.end(db, End::Lost { successor, proof: lost.proof().clone() });
        rtdb_reclaim_ledger::collection::ContinuedLoss::new(&lost, successor)
    }

    /// Records the cut lost by `lost`, as the pass that releases its log does, so what is left of it may go.
    pub async fn record_loss(&self, lost: rtdb_reclaim_ledger::collection::ContinuedLoss) -> Result<()> {
        let version = rtdb_fold_persisted::durable_roots::newest_cold(self.store.as_ref(), lost.database()).await?
            .map(|root| root.version_line()?.version(lost.end()))
            .transpose()?
            .unwrap_or(rtdb_storage_encoding::coord::Version(lost.end().0));
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref())
            .record_lost_cut(lost, version).await
    }

    /// The newest root object of `db`, which a database at rest stands on.
    pub async fn image_of(&self, db: Uuid) -> ColdImage {
        self.storage.newest_root(db).await.unwrap().expect("the database has a root")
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

    /// Node `node`'s writer of `db`: it wakes a database at rest, or takes it over from a writer that fell silent. The same
    /// node again is a restart of it.
    pub async fn writer(&self, db: Uuid, node: u8) -> Result<WriterCore> { self.open(self.opener(node), db, None, Held::default()).await }

    pub async fn writer_with_grant(&self, db: Uuid, node: u8, grant: crate::SeatGrant) -> Result<WriterCore> {
        self.open(self.opener(node), db, Some(grant), Held::default()).await
    }

    /// [`Self::writer`], whose appends answer when `gate` says so.
    pub(crate) async fn gated_writer(&self, db: Uuid, node: u8, gate: &Arc<Gate>) -> Result<WriterCore> {
        self.open(self.opener(node), db, None, Held { gate: Some(gate), region: None }).await
    }

    /// [`Self::writer`] in a cell whose region answers as `region` does.
    pub(crate) async fn regional_writer(&self, db: Uuid, node: u8, region: &Arc<Region>, gate: Option<&Arc<Gate>>) -> Result<WriterCore> {
        self.open(self.opener(node), db, None, Held { gate, region: Some(region) }).await
    }

    /// [`Self::writer`], opened by `opener`.
    pub async fn writer_of(&self, opener: DatabaseOpener, db: Uuid) -> Result<WriterCore> { self.open(opener, db, None, Held::default()).await }

    async fn open(
        &self, opener: DatabaseOpener, db: Uuid, grant: Option<crate::SeatGrant>, held: Held<'_>,
    ) -> Result<WriterCore> {
        let won = opener.log().open_writer(DatabaseId::from_uuid(db)).await.map_err(rtdb_log::MutationError::anomaly)?;
        let mut database = opener.writer_core(db).await?;
        if let Some(gate) = held.gate { database.db_log.gate_appends(Arc::clone(gate)); }
        if let Some(region) = held.region { database.db_log.set_fence(region.fence()); }
        match grant {
            Some(grant) => database.seat_lifecycle().open_writer_with_grant(won, grant).await?,
            None => database.seat_lifecycle().open_writer(won).await?,
        };
        Ok(database)
    }

    /// The frame that `db` committed at `at`. `None` past the end of its log or once retired.
    pub async fn frame(&self, db: Uuid, at: Lsn) -> Result<Option<Frame>> {
        use futures::StreamExt;
        if at > self.committed(db).await? { return Ok(None); }
        let mut frames = match self.observer.read(DatabaseId::from_uuid(db), at, at) {
            Ok(frames) => frames,
            Err(StorageRefusal::Gone | StorageRefusal::NotFound) => return Ok(None),
            Err(error) => return Err(error.anomaly()),
        };
        match frames.next().await.transpose() {
            Ok(frame) => Ok(frame.map(|(_, frame)| frame)),
            Err(StorageRefusal::Gone | StorageRefusal::NotFound) => Ok(None),
            Err(error) => Err(error.anomaly()),
        }
    }

    /// A reader of `db` that never appends: its root, and every committed record above it.
    pub async fn reader(&self, db: Uuid) -> Result<WriterCore> {
        self.opener(OBSERVER).opened_reader(db, crate::pipeline::seat::ReadHead::Latest).await
    }
}

fn open_terms() -> rtdb_history::lineage::BirthTerms {
    use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement};
    BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]))
}
